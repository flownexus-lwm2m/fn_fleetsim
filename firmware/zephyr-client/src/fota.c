/*
 * Copyright (c) 2026 Jonas Remmert
 *
 * SPDX-License-Identifier: Apache-2.0
 */

#include <errno.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>

#include <zephyr/kernel.h>
#include <zephyr/logging/log.h>
#include <zephyr/logging/log_ctrl.h>
#include <zephyr/net/http/client.h>
#include <zephyr/net/lwm2m.h>
#include <zephyr/net/socket.h>
#if defined(CONFIG_LWM2M_DTLS_SUPPORT)
#include <zephyr/net/tls_credentials.h>
#endif
#if defined(CONFIG_ARCH_POSIX)
#include <posix_board_if.h>
#else
#include <zephyr/sys/reboot.h>
#endif

#include "app.h"

LOG_MODULE_REGISTER(sim_fota, LOG_LEVEL_INF);

#define FOTA_URI_MAX_LEN 256
#define FOTA_HTTP_BUF_LEN 1024
#define FOTA_PATH_MAX_LEN 512
#define FOTA_HEADER_PEEK_LEN 128

#define FOTA_STATE_DIR_ENV "FN_FLEETSIM_STATE_DIR"
#define FOTA_SLOT_FILENAME "fota_slot.bin"
#define FOTA_STATE_FILENAME "fota_state.txt"
#define FOTA_STATE_TMP_FILENAME "fota_state.txt.tmp"

#define FOTA_WORKQ_STACK_SIZE 4096
#define FOTA_WORKQ_PRIORITY K_PRIO_PREEMPT(7)

K_THREAD_STACK_DEFINE(fota_workq_stack, FOTA_WORKQ_STACK_SIZE);
static struct k_work_q fota_workq;

struct download_ctx {
	FILE *slot_fp;
	size_t payload_len;
	int http_status;
	int io_err;
	uint32_t my_gen;
	bool completed;
	bool cancelled;
	bool stall_handled;
	bool stalled_aborted;
};

struct fota_ctx {
	char pending_uri[FOTA_URI_MAX_LEN];
	char work_uri[FOTA_URI_MAX_LEN];
	uint8_t recv_buf[FOTA_HTTP_BUF_LEN];
	struct download_ctx dl;
	FILE *push_fp;
	uint8_t pending_boot_result;
	bool rollback_pending;
	char rollback_to[SIM_FW_VER_MAX_LEN];
	uint32_t generation;
	bool cancel_requested;
	int active_sock;
};

static K_MUTEX_DEFINE(uri_mutex);
static struct fota_ctx fota = {
	.active_sock = -1,
};

static const char *get_state_dir(void)
{
	const char *dir = getenv(FOTA_STATE_DIR_ENV);

	if (dir == NULL || dir[0] == '\0') {
		return ".";
	}
	return dir;
}

static int ensure_dir_exists(const char *dir)
{
	char tmp[FOTA_PATH_MAX_LEN];
	size_t len = strlen(dir);

	if (len == 0 || len >= sizeof(tmp)) {
		return -EINVAL;
	}
	memcpy(tmp, dir, len + 1);

	for (char *p = tmp + 1; *p != '\0'; p++) {
		if (*p == '/') {
			*p = '\0';
			if (mkdir(tmp, 0755) != 0 && errno != EEXIST) {
				return -errno;
			}
			*p = '/';
		}
	}

	if (mkdir(tmp, 0755) != 0 && errno != EEXIST) {
		return -errno;
	}
	return 0;
}

static int build_state_path(char *out, size_t out_len, const char *filename)
{
	const char *dir = get_state_dir();
	int n = snprintf(out, out_len, "%s/%s", dir, filename);

	if (n < 0 || (size_t)n >= out_len) {
		return -ENAMETOOLONG;
	}
	return 0;
}

static int save_fota_state_full(const char *fw_version, uint8_t update_result,
				const char *rollback_to, bool rollback_pending)
{
	char tmp_path[FOTA_PATH_MAX_LEN];
	char final_path[FOTA_PATH_MAX_LEN];
	FILE *fp;
	int ret;

	ret = ensure_dir_exists(get_state_dir());
	if (ret < 0) {
		return ret;
	}
	ret = build_state_path(tmp_path, sizeof(tmp_path), FOTA_STATE_TMP_FILENAME);
	if (ret < 0) {
		return ret;
	}
	ret = build_state_path(final_path, sizeof(final_path), FOTA_STATE_FILENAME);
	if (ret < 0) {
		return ret;
	}

	fp = fopen(tmp_path, "w");
	if (fp == NULL) {
		return -errno;
	}

	if (rollback_pending && rollback_to != NULL && rollback_to[0] != '\0') {
		ret = fprintf(fp, "fw_version=%s\nupdate_result=%u\nrollback_to=%s\nrollback_pending=1\n",
			      fw_version, update_result, rollback_to);
	} else {
		ret = fprintf(fp, "fw_version=%s\nupdate_result=%u\nrollback_pending=0\n",
			      fw_version, update_result);
	}

	if (ret < 0 || fflush(fp) != 0) {
		int err = -errno;

		fclose(fp);
		return err;
	}

	if (fclose(fp) != 0) {
		return -errno;
	}

	if (rename(tmp_path, final_path) != 0) {
		return -errno;
	}
	return 0;
}

static int save_fota_state(const char *fw_version, uint8_t update_result)
{
	return save_fota_state_full(fw_version, update_result, NULL, false);
}

static void fota_reboot_now(void)
{
	LOG_PANIC();
	fflush(stdout);
	k_msleep(100);
#if defined(CONFIG_ARCH_POSIX)
	posix_exit(0);
#else
	sys_reboot(SYS_REBOOT_COLD);
#endif
}

static void rollback_work_handler(struct k_work *work)
{
	const char *bad_ver = device_get_firmware_version();
	int ret;

	ARG_UNUSED(work);

	if (!fota.rollback_pending || fota.rollback_to[0] == '\0') {
		return;
	}

	LOG_WRN("FOTA rollback triggered from=%s to=%s", bad_ver, fota.rollback_to);
	ret = save_fota_state_full(fota.rollback_to, RESULT_UPDATE_FAILED, NULL, false);
	if (ret < 0) {
		LOG_ERR("Failed to persist rollback state (%d)", ret);
	}
	LOG_INF("FOTA reboot requested old=%s new=%s", bad_ver, fota.rollback_to);
	fota_reboot_now();
}

static K_WORK_DELAYABLE_DEFINE(rollback_work, rollback_work_handler);

static void trim_eol(char *s)
{
	size_t len = strlen(s);

	while (len > 0 && (s[len - 1] == '\n' || s[len - 1] == '\r' || s[len - 1] == ' ' ||
			   s[len - 1] == '\t')) {
		s[--len] = '\0';
	}
}

static void load_fota_state(void)
{
	char state_path[FOTA_PATH_MAX_LEN];
	char line[128];
	char loaded_ver[SIM_FW_VER_MAX_LEN] = {0};
	char loaded_rollback_to[SIM_FW_VER_MAX_LEN] = {0};
	unsigned long loaded_result = 0;
	bool has_result = false;
	bool loaded_rollback_pending = false;
	FILE *fp;

	if (build_state_path(state_path, sizeof(state_path), FOTA_STATE_FILENAME) < 0) {
		return;
	}

	fp = fopen(state_path, "r");
	if (fp == NULL) {
		return;
	}

	while (fgets(line, sizeof(line), fp) != NULL) {
		trim_eol(line);
		if (strncmp(line, "fw_version=", 11) == 0 && line[11] != '\0') {
			strncpy(loaded_ver, line + 11, sizeof(loaded_ver) - 1);
			loaded_ver[sizeof(loaded_ver) - 1] = '\0';
		} else if (strncmp(line, "update_result=", 14) == 0) {
			char *end;
			unsigned long val = strtoul(line + 14, &end, 10);

			if (end != line + 14 && *end == '\0' && val <= RESULT_UNSUP_PROTO) {
				loaded_result = val;
				has_result = true;
			}
		} else if (strncmp(line, "rollback_to=", 12) == 0 && line[12] != '\0') {
			strncpy(loaded_rollback_to, line + 12, sizeof(loaded_rollback_to) - 1);
			loaded_rollback_to[sizeof(loaded_rollback_to) - 1] = '\0';
		} else if (strncmp(line, "rollback_pending=", 17) == 0) {
			loaded_rollback_pending = (strcmp(line + 17, "1") == 0);
		}
	}
	fclose(fp);

	if (loaded_ver[0] != '\0') {
		int ret = device_set_firmware_version(loaded_ver);

		if (ret < 0) {
			LOG_ERR("Failed to apply persisted firmware version %s (%d)",
				loaded_ver, ret);
		} else {
			LOG_INF("Loaded persisted firmware version: %s", loaded_ver);
		}
	}

	if (loaded_rollback_pending && loaded_rollback_to[0] != '\0') {
		fota.rollback_pending = true;
		strncpy(fota.rollback_to, loaded_rollback_to, sizeof(fota.rollback_to) - 1);
		fota.rollback_to[sizeof(fota.rollback_to) - 1] = '\0';
		LOG_WRN("Pending FOTA rollback armed: %s -> %s (waiting for registration)",
			device_get_firmware_version(), fota.rollback_to);
	}

	if (has_result && loaded_result != RESULT_DEFAULT) {
		lwm2m_registry_lock();
		(void)lwm2m_set_u8(&LWM2M_OBJ(LWM2M_OBJECT_FIRMWARE_ID, 0, 3), STATE_IDLE);
		(void)lwm2m_set_u8(&LWM2M_OBJ(LWM2M_OBJECT_FIRMWARE_ID, 0, 5),
				   (uint8_t)loaded_result);
		lwm2m_registry_unlock();
		fota.pending_boot_result = (uint8_t)loaded_result;
		LOG_INF("Loaded persisted FOTA update_result=%lu", loaded_result);
		LOG_INF("FOTA update applied version=%s result=%lu",
			device_get_firmware_version(), loaded_result);
	}
}

static int report(bool with_result)
{
	struct lwm2m_ctx *ctx = lwm2m_rd_client_ctx();
	const struct lwm2m_obj_path paths[] = {
		LWM2M_OBJ(LWM2M_OBJECT_FIRMWARE_ID, 0, 3),
		LWM2M_OBJ(LWM2M_OBJECT_FIRMWARE_ID, 0, 5),
	};

	if (!IS_ENABLED(CONFIG_SIM_FOTA_SEND_REPORT)) {
		return 0;
	}
	if (ctx == NULL) {
		return -ENOTCONN;
	}

	return lwm2m_send_cb(ctx, paths, with_result ? 2 : 1, NULL);
}

int fota_set_state(uint8_t state)
{
	int ret = lwm2m_set_u8(&LWM2M_OBJ(LWM2M_OBJECT_FIRMWARE_ID, 0, 3), state);

	return ret < 0 ? ret : report(false);
}

int fota_set_result(uint8_t result)
{
	return fota_report_state_result(STATE_IDLE, result);
}

int fota_report_state_result(uint8_t state, uint8_t result)
{
	int ret;

	lwm2m_registry_lock();
	ret = lwm2m_set_u8(&LWM2M_OBJ(LWM2M_OBJECT_FIRMWARE_ID, 0, 3), state);
	if (ret == 0) {
		ret = lwm2m_set_u8(&LWM2M_OBJ(LWM2M_OBJECT_FIRMWARE_ID, 0, 5), result);
	}
	lwm2m_registry_unlock();
	return ret < 0 ? ret : report(true);
}

static void boot_report_work_handler(struct k_work *work)
{
	uint8_t result = fota.pending_boot_result;
	int ret;

	ARG_UNUSED(work);

	if (result == RESULT_DEFAULT) {
		return;
	}

	ret = fota_report_state_result(STATE_IDLE, result);
	if (ret < 0) {
		LOG_WRN("Failed to report post-reboot FOTA result (%d)", ret);
	}
	fota.pending_boot_result = RESULT_DEFAULT;

	/* Keep persisted fw_version while clearing pending update_result for future restarts. */
	(void)save_fota_state(device_get_firmware_version(), RESULT_DEFAULT);
}

static K_WORK_DEFINE(boot_report_work, boot_report_work_handler);

void fota_on_registration_complete(void)
{
	if (fota.pending_boot_result != RESULT_DEFAULT) {
		k_work_submit(&boot_report_work);
	}
	if (fota.rollback_pending) {
		k_work_reschedule(&rollback_work, K_SECONDS(2));
	}
}

static int parse_http_uri(const char *uri, char *host, size_t host_len,
			  uint16_t *port, const char **path, bool *tls)
{
	const char *p;
	const char *slash;
	const char *colon;
	size_t hlen;

	if (strncmp(uri, "http://", 7) == 0) {
		*tls = false;
		p = uri + 7;
	} else if (IS_ENABLED(CONFIG_LWM2M_DTLS_SUPPORT) && strncmp(uri, "https://", 8) == 0) {
		*tls = true;
		p = uri + 8;
	} else {
		return -EINVAL;
	}

	slash = strchr(p, '/');
	if (slash == NULL) {
		*path = "/";
		slash = p + strlen(p);
	} else {
		*path = slash;
	}

	colon = memchr(p, ':', (size_t)(slash - p));
	if (colon != NULL) {
		char *end;
		unsigned long parsed = strtoul(colon + 1, &end, 10);

		if (end != slash || parsed == 0 || parsed > 65535) {
			return -EINVAL;
		}
		*port = (uint16_t)parsed;
		hlen = (size_t)(colon - p);
	} else {
		*port = *tls ? 443 : 80;
		hlen = (size_t)(slash - p);
	}

	if (hlen == 0 || hlen >= host_len) {
		return -EINVAL;
	}
	memcpy(host, p, hlen);
	host[hlen] = '\0';
	return 0;
}

static bool download_is_aborted(uint32_t my_gen)
{
	bool aborted;

	k_mutex_lock(&uri_mutex, K_FOREVER);
	aborted = fota.cancel_requested || fota.generation != my_gen;
	k_mutex_unlock(&uri_mutex);
	return aborted;
}

static int http_response_cb(struct http_response *rsp, enum http_final_call final_data,
			    void *user_data)
{
	struct download_ctx *ctx = user_data;

	if (download_is_aborted(ctx->my_gen)) {
		ctx->cancelled = true;
		return -ECANCELED;
	}

	ctx->http_status = rsp->http_status_code;

	/* Stall mid-transfer after receiving HTTP headers / first chunk (B70). */
	if (!ctx->stall_handled && ctx->http_status == 200) {
		struct sim_fault_state fs;

		sim_fault_get_state(&fs);
		if (fs.fota_stall) {
			int64_t start_ms = k_uptime_get();

			ctx->stall_handled = true;
			LOG_WRN("FOTA fault triggered kind=stall");
			while (true) {
				if (download_is_aborted(ctx->my_gen)) {
					ctx->cancelled = true;
					return -ECANCELED;
				}
				sim_fault_get_state(&fs);
				if (!fs.fota_stall) {
					break;
				}
				if (fs.fota_stall_abort_ms > 0U &&
				    (uint64_t)(k_uptime_get() - start_ms) >=
					    fs.fota_stall_abort_ms) {
					ctx->stalled_aborted = true;
					return -ETIMEDOUT;
				}
				k_msleep(50);
			}
		}
	}

	if (ctx->http_status == 200 && ctx->io_err == 0 && rsp->body_frag_len > 0) {
		if (ctx->slot_fp == NULL) {
			ctx->io_err = -EIO;
		} else {
			size_t written = fwrite(rsp->body_frag_start, 1, rsp->body_frag_len,
						ctx->slot_fp);

			if (written != rsp->body_frag_len) {
				ctx->io_err = -EIO;
			} else {
				ctx->payload_len += written;
			}
		}
	}
	if (final_data == HTTP_DATA_FINAL) {
		ctx->completed = true;
	}
	return 0;
}

static int open_fota_socket(const char *host, bool tls)
{
	int sock = zsock_socket(AF_INET, SOCK_STREAM, tls ? IPPROTO_TLS_1_2 : IPPROTO_TCP);

	if (sock < 0 || !tls) {
		return sock;
	}
#if defined(CONFIG_LWM2M_DTLS_SUPPORT)
	sec_tag_t tags[] = {CONFIG_SIM_FOTA_TLS_TAG};
	int verify = ZSOCK_TLS_PEER_VERIFY_REQUIRED;

	if (zsock_setsockopt(sock, ZSOCK_SOL_TLS, ZSOCK_TLS_SEC_TAG_LIST, tags, sizeof(tags)) < 0 ||
	    zsock_setsockopt(sock, ZSOCK_SOL_TLS, ZSOCK_TLS_HOSTNAME, host, strlen(host) + 1) < 0 ||
	    zsock_setsockopt(sock, ZSOCK_SOL_TLS, ZSOCK_TLS_PEER_VERIFY, &verify,
			     sizeof(verify)) < 0) {
		int err = errno;

		zsock_close(sock);
		errno = err;
		return -1;
	}
#else
	ARG_UNUSED(host);
#endif
	return sock;
}

static int download_http_to_slot(struct download_ctx *ctx, uint8_t *recv_buf, size_t recv_buf_len,
				 const char *host, uint16_t port, const char *path, bool tls,
				 uint32_t my_gen)
{
	char slot_path[FOTA_PATH_MAX_LEN];
	struct sockaddr_in addr;
	struct http_request req;
	int sock;
	int ret;

	memset(ctx, 0, sizeof(*ctx));
	ctx->my_gen = my_gen;

	ret = ensure_dir_exists(get_state_dir());
	if (ret < 0) {
		return ret;
	}
	ret = build_state_path(slot_path, sizeof(slot_path), FOTA_SLOT_FILENAME);
	if (ret < 0) {
		return ret;
	}

	ctx->slot_fp = fopen(slot_path, "wb");
	if (ctx->slot_fp == NULL) {
		LOG_ERR("Cannot open %s for writing (%d)", slot_path, errno);
		return -errno;
	}

	memset(&addr, 0, sizeof(addr));
	addr.sin_family = AF_INET;
	addr.sin_port = htons(port);
	if (zsock_inet_pton(AF_INET, host, &addr.sin_addr) != 1) {
		struct zsock_addrinfo hints = {.ai_family = AF_INET, .ai_socktype = SOCK_STREAM};
		struct zsock_addrinfo *res = NULL;

		if (zsock_getaddrinfo(host, NULL, &hints, &res) != 0 || res == NULL) {
			LOG_ERR("Cannot resolve %s", host);
			ret = -EINVAL;
			goto out_close;
		}
		addr.sin_addr = ((struct sockaddr_in *)res->ai_addr)->sin_addr;
		zsock_freeaddrinfo(res);
	}

	sock = open_fota_socket(host, tls);
	if (sock < 0) {
		ret = -errno;
		goto out_close;
	}

	k_mutex_lock(&uri_mutex, K_FOREVER);
	if (fota.cancel_requested) {
		ctx->cancelled = true;
		k_mutex_unlock(&uri_mutex);
		zsock_close(sock);
		ret = -ECANCELED;
		goto out_close;
	}
	fota.active_sock = sock;
	k_mutex_unlock(&uri_mutex);

	ret = zsock_connect(sock, (struct sockaddr *)&addr, sizeof(addr));
	if (ret < 0) {
		ret = -errno;
		goto out_close_sock;
	}

	memset(&req, 0, sizeof(req));
	req.method = HTTP_GET;
	req.url = path;
	req.host = host;
	req.protocol = "HTTP/1.1";
	req.response = http_response_cb;
	req.recv_buf = recv_buf;
	req.recv_buf_len = recv_buf_len;

	ret = http_client_req(sock, &req, 30000, ctx);

out_close_sock:
	k_mutex_lock(&uri_mutex, K_FOREVER);
	fota.active_sock = -1;
	k_mutex_unlock(&uri_mutex);
	zsock_close(sock);

out_close:
	if (ctx->slot_fp != NULL) {
		if (fflush(ctx->slot_fp) != 0 && ctx->io_err == 0) {
			ctx->io_err = -errno;
		}
		if (fclose(ctx->slot_fp) != 0 && ctx->io_err == 0) {
			ctx->io_err = -errno;
		}
		ctx->slot_fp = NULL;
	}
	return ret;
}

static bool slot_starts_with(const uint8_t *buf, size_t len, const char *prefix)
{
	size_t plen = strlen(prefix);

	return len >= plen && memcmp(buf, prefix, plen) == 0;
}

static void bump_version(const char *current, char *out, size_t out_len)
{
	const char *last_dot = strrchr(current, '.');

	if (last_dot != NULL && last_dot[1] != '\0') {
		char *end;
		unsigned long patch = strtoul(last_dot + 1, &end, 10);

		if (end != last_dot + 1 && *end == '\0') {
			size_t prefix_len = (size_t)(last_dot - current) + 1;

			snprintf(out, out_len, "%.*s%lu", (int)prefix_len, current, patch + 1);
			return;
		}
	}

	snprintf(out, out_len, "%s.1", current);
}

static void extract_tag_version(const uint8_t *buf, size_t len, size_t prefix_len,
				char *out, size_t out_len)
{
	size_t i = prefix_len;
	size_t pos = 0;

	while (i < len && pos < out_len - 1 && buf[i] != '\n' && buf[i] != '\r' &&
	       buf[i] != '\0') {
		out[pos++] = (char)buf[i++];
	}
	out[pos] = '\0';
	trim_eol(out);
}

static int inspect_slot_header(uint8_t *hdr, size_t hdr_cap, size_t *out_len)
{
	char slot_path[FOTA_PATH_MAX_LEN];
	FILE *fp;
	size_t n;

	if (build_state_path(slot_path, sizeof(slot_path), FOTA_SLOT_FILENAME) < 0) {
		return -ENAMETOOLONG;
	}
	fp = fopen(slot_path, "rb");
	if (fp == NULL) {
		return -errno;
	}
	n = fread(hdr, 1, hdr_cap, fp);
	fclose(fp);
	*out_len = n;
	return 0;
}

static void download_work_handler(struct k_work *work)
{
	char host[128];
	uint16_t port = 0;
	const char *path = NULL;
	bool tls = false;
	uint8_t hdr[FOTA_HEADER_PEEK_LEN];
	size_t hdr_len = 0;
	uint32_t my_gen;
	struct sim_fault_state fs;
	int ret;

	ARG_UNUSED(work);

	k_mutex_lock(&uri_mutex, K_FOREVER);
	if (fota.cancel_requested) {
		k_mutex_unlock(&uri_mutex);
		LOG_INF("FOTA download aborted before start");
		return;
	}
	my_gen = fota.generation;
	memcpy(fota.work_uri, fota.pending_uri, sizeof(fota.work_uri));
	k_mutex_unlock(&uri_mutex);

	if (parse_http_uri(fota.work_uri, host, sizeof(host), &port, &path, &tls) < 0) {
		LOG_ERR("FOTA download failed uri=%s result=%u", fota.work_uri, RESULT_INVALID_URI);
		fota_report_state_result(STATE_IDLE, RESULT_INVALID_URI);
		return;
	}

	LOG_INF("FOTA download started uri=%s", fota.work_uri);
	fota_report_state_result(STATE_DOWNLOADING, RESULT_DEFAULT);

	ret = download_http_to_slot(&fota.dl, fota.recv_buf, sizeof(fota.recv_buf), host, port,
				    path, tls, my_gen);
	if (fota.dl.cancelled || download_is_aborted(my_gen)) {
		LOG_INF("FOTA download aborted");
		return;
	}
	if (fota.dl.stalled_aborted || ret < 0 || !fota.dl.completed) {
		LOG_ERR("FOTA download failed uri=%s result=%u", fota.work_uri,
			RESULT_CONNECTION_LOST);
		fota_report_state_result(STATE_IDLE, RESULT_CONNECTION_LOST);
		return;
	}
	if (fota.dl.http_status != 200) {
		LOG_ERR("FOTA download failed uri=%s result=%u", fota.work_uri,
			RESULT_UPDATE_FAILED);
		fota_report_state_result(STATE_IDLE, RESULT_UPDATE_FAILED);
		return;
	}
	if (fota.dl.io_err != 0) {
		LOG_ERR("FOTA download failed uri=%s result=%u", fota.work_uri, RESULT_NO_STORAGE);
		fota_report_state_result(STATE_IDLE, RESULT_NO_STORAGE);
		return;
	}
	if (fota.dl.payload_len == 0) {
		LOG_ERR("FOTA download failed uri=%s result=%u", fota.work_uri,
			RESULT_INTEGRITY_FAILED);
		fota_report_state_result(STATE_IDLE, RESULT_INTEGRITY_FAILED);
		return;
	}

	sim_fault_get_state(&fs);
	if (fs.fota_corrupt) {
		LOG_WRN("FOTA fault triggered kind=corrupt");
		LOG_ERR("FOTA download failed uri=%s result=%u", fota.work_uri,
			RESULT_INTEGRITY_FAILED);
		fota_report_state_result(STATE_IDLE, RESULT_INTEGRITY_FAILED);
		return;
	}

	if (inspect_slot_header(hdr, sizeof(hdr), &hdr_len) == 0 &&
	    slot_starts_with(hdr, hdr_len, "CORRUPT")) {
		LOG_ERR("FOTA download failed uri=%s result=%u", fota.work_uri,
			RESULT_INTEGRITY_FAILED);
		fota_report_state_result(STATE_IDLE, RESULT_INTEGRITY_FAILED);
		return;
	}

	if (download_is_aborted(my_gen)) {
		LOG_INF("FOTA download aborted");
		return;
	}

	LOG_INF("FOTA download complete uri=%s bytes=%zu", fota.work_uri, fota.dl.payload_len);
	fota_set_state(STATE_DOWNLOADED);
}

static K_WORK_DEFINE(download_work, download_work_handler);

static void updating_work_handler(struct k_work *work)
{
	uint8_t hdr[FOTA_HEADER_PEEK_LEN];
	size_t hdr_len = 0;
	char next_ver[SIM_FW_VER_MAX_LEN] = {0};
	int ret;

	ARG_UNUSED(work);

	ret = report(false);
	if (ret < 0) {
		LOG_WRN("Cannot report STATE_UPDATING (%d); continuing apply", ret);
	}

	if (inspect_slot_header(hdr, sizeof(hdr), &hdr_len) == 0) {
		if (slot_starts_with(hdr, hdr_len, "FW:ROLLBACK")) {
			LOG_WRN("Simulated rollback triggered; reporting RESULT_UPDATE_FAILED");
			fota_report_state_result(STATE_IDLE, RESULT_UPDATE_FAILED);
			return;
		}
		if (slot_starts_with(hdr, hdr_len, "FW:")) {
			extract_tag_version(hdr, hdr_len, 3, next_ver, sizeof(next_ver));
		} else if (slot_starts_with(hdr, hdr_len, "VERSION=")) {
			extract_tag_version(hdr, hdr_len, 8, next_ver, sizeof(next_ver));
		}
	}

	const char *old_ver = device_get_firmware_version();
	struct sim_fault_state fs;

	if (next_ver[0] == '\0') {
		bump_version(old_ver, next_ver, sizeof(next_ver));
	}

	sim_fault_get_state(&fs);
	if (fs.fota_rollback) {
		ret = save_fota_state_full(next_ver, RESULT_DEFAULT, old_ver, true);
	} else {
		ret = save_fota_state(next_ver, RESULT_SUCCESS);
	}
	if (ret < 0) {
		LOG_ERR("Failed to persist FOTA state (%d)", ret);
		fota_report_state_result(STATE_IDLE, RESULT_NO_STORAGE);
		return;
	}

	LOG_INF("FOTA reboot requested old=%s new=%s", old_ver, next_ver);
	fota_reboot_now();
}

static K_WORK_DEFINE(updating_work, updating_work_handler);

static int package_write_cb(uint16_t obj_inst_id, uint16_t res_id, uint16_t res_inst_id,
			    uint8_t *data, uint16_t data_len, bool last_block, size_t total_size,
			    size_t offset)
{
	char slot_path[FOTA_PATH_MAX_LEN];
	int ret;

	ARG_UNUSED(obj_inst_id);
	ARG_UNUSED(res_id);
	ARG_UNUSED(res_inst_id);
	ARG_UNUSED(total_size);

	if (offset == 0) {
		if (fota.push_fp != NULL) {
			fclose(fota.push_fp);
			fota.push_fp = NULL;
		}
		ret = ensure_dir_exists(get_state_dir());
		if (ret < 0) {
			return -ENOSPC;
		}
		ret = build_state_path(slot_path, sizeof(slot_path), FOTA_SLOT_FILENAME);
		if (ret < 0) {
			return -ENOSPC;
		}
		fota.push_fp = fopen(slot_path, "wb");
		if (fota.push_fp == NULL) {
			return -ENOSPC;
		}
	}

	if (fota.push_fp == NULL) {
		return -EFAULT;
	}

	if (data_len > 0 && fwrite(data, 1, data_len, fota.push_fp) != data_len) {
		fclose(fota.push_fp);
		fota.push_fp = NULL;
		return -ENOSPC;
	}

	if (last_block) {
		int close_err = 0;

		if (fflush(fota.push_fp) != 0) {
			close_err = -ENOSPC;
		}
		if (fclose(fota.push_fp) != 0) {
			close_err = -ENOSPC;
		}
		fota.push_fp = NULL;
		if (close_err != 0) {
			return close_err;
		}
		LOG_INF("FOTA CoAP push complete (%s/%s)", get_state_dir(), FOTA_SLOT_FILENAME);
	}

	return 0;
}

static void *package_uri_pre_write_cb(uint16_t obj_inst_id, uint16_t res_id, uint16_t res_inst_id,
				      size_t *data_len)
{
	void *package_uri = NULL;

	ARG_UNUSED(obj_inst_id);
	ARG_UNUSED(res_id);
	ARG_UNUSED(res_inst_id);

	(void)lwm2m_get_res_buf(&LWM2M_OBJ(LWM2M_OBJECT_FIRMWARE_ID, 0, 1), &package_uri, NULL,
				NULL, NULL);
	return sim_fault_divert_write(package_uri, data_len);
}

static int package_uri_cb(uint16_t obj_inst_id, uint16_t res_id, uint16_t res_inst_id,
			  uint8_t *data, uint16_t data_len, bool last_block, size_t total_size,
			  size_t offset)
{
	int ferr;

	ARG_UNUSED(obj_inst_id);
	ARG_UNUSED(res_id);
	ARG_UNUSED(res_inst_id);
	ARG_UNUSED(last_block);
	ARG_UNUSED(total_size);
	ARG_UNUSED(offset);

	ferr = sim_fault_check_diverted_write(data);
	if (ferr < 0) {
		return ferr;
	}

	LOG_INF("write 5/0/1=%.*s", data_len, (char *)data);
	if (data_len == 0 || data[0] == '\0') {
		int sock_to_abort;

		k_mutex_lock(&uri_mutex, K_FOREVER);
		fota.generation++;
		fota.cancel_requested = true;
		sock_to_abort = fota.active_sock;
		k_mutex_unlock(&uri_mutex);

		(void)k_work_cancel(&download_work);
		if (sock_to_abort >= 0) {
			(void)zsock_shutdown(sock_to_abort, ZSOCK_SHUT_RDWR);
		}
		if (fota.push_fp != NULL) {
			fclose(fota.push_fp);
			fota.push_fp = NULL;
		}
		fota_report_state_result(STATE_IDLE, RESULT_DEFAULT);
		return 0;
	}

	(void)lwm2m_set_u8(&LWM2M_OBJ(LWM2M_OBJECT_FIRMWARE_ID, 0, 5), RESULT_DEFAULT);
	if (data_len >= sizeof(fota.pending_uri)) {
		LOG_ERR("FOTA URI too long (%u bytes)", data_len);
		fota_report_state_result(STATE_IDLE, RESULT_INVALID_URI);
		return 0;
	}

	k_mutex_lock(&uri_mutex, K_FOREVER);
	fota.generation++;
	fota.cancel_requested = false;
	memcpy(fota.pending_uri, data, data_len);
	fota.pending_uri[data_len] = '\0';
	k_mutex_unlock(&uri_mutex);

	k_work_submit_to_queue(&fota_workq, &download_work);
	return 0;
}

static int update_cb(uint16_t obj_inst_id, uint8_t *args, uint16_t args_len)
{
	int ferr;

	ARG_UNUSED(obj_inst_id);
	ARG_UNUSED(args);
	ARG_UNUSED(args_len);

	ferr = sim_fault_check_coap_error();
	if (ferr < 0) {
		return ferr;
	}

	LOG_INF("execute 5/0/2 (update)");
	k_work_submit(&updating_work);
	return 0;
}

int fota_obj_init(void)
{
	const struct k_work_queue_config cfg = {
		.name = "fota_workq",
	};

	k_work_queue_init(&fota_workq);
	k_work_queue_start(&fota_workq, fota_workq_stack, K_THREAD_STACK_SIZEOF(fota_workq_stack),
			   FOTA_WORKQ_PRIORITY, &cfg);

	load_fota_state();
	lwm2m_firmware_set_write_cb(package_write_cb);
	lwm2m_firmware_set_update_cb(update_cb);
	(void)lwm2m_register_pre_write_callback(&LWM2M_OBJ(LWM2M_OBJECT_FIRMWARE_ID, 0, 1),
						package_uri_pre_write_cb);
	return lwm2m_register_post_write_callback(&LWM2M_OBJ(LWM2M_OBJECT_FIRMWARE_ID, 0, 1),
						  package_uri_cb);
}
