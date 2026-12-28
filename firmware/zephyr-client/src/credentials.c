/*
 * Copyright (c) 2026 Jonas Remmert
 *
 * SPDX-License-Identifier: Apache-2.0
 */

#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include <zephyr/kernel.h>
#include <zephyr/logging/log.h>
#include <zephyr/net/lwm2m.h>
#include <zephyr/net/socket.h>
#include <zephyr/net/tls_credentials.h>

#include "app.h"

LOG_MODULE_REGISTER(sim_credentials, LOG_LEVEL_INF);

#define CERT_DIR_ENV "FN_FLEETSIM_CERT_DIR"
#define TLS_SERVER_NAME_ENV "FN_FLEETSIM_TLS_SERVER_NAME"
#define CERT_PATH_MAX_LEN 512
#define CERT_FILE_MAX_LEN 16384
#define TLS_SERVER_NAME_MAX_LEN 256

#define CA_ROOT_FILENAME "ca-root.pem"
#define DEVICE_CHAIN_FILENAME "device-chain.pem"
#define DEVICE_KEY_FILENAME "device.key"

struct pem_buf {
	unsigned char data[CERT_FILE_MAX_LEN];
	size_t len; /* includes trailing NUL for PEM parsing */
};

static struct pem_buf ca_root_pem;
static struct pem_buf device_chain_pem;
static struct pem_buf device_key_pem;
static char tls_server_name_override[TLS_SERVER_NAME_MAX_LEN];
static bool creds_loaded;

static int read_pem_file(const char *dir, const char *filename, struct pem_buf *out)
{
	char path[CERT_PATH_MAX_LEN];
	FILE *fp;
	size_t n;
	int extra;
	int plen;

	plen = snprintf(path, sizeof(path), "%s/%s", dir, filename);
	if (plen < 0 || (size_t)plen >= sizeof(path)) {
		LOG_ERR("Credential path too long: %s/%s", dir, filename);
		return -ENAMETOOLONG;
	}

	fp = fopen(path, "rb");
	if (fp == NULL) {
		LOG_ERR("Missing or unreadable credential file: %s (%d)", path, errno);
		return -errno;
	}

	n = fread(out->data, 1, sizeof(out->data) - 1, fp);
	if (ferror(fp)) {
		int err = -errno;

		fclose(fp);
		LOG_ERR("Failed reading credential file: %s (%d)", path, err);
		return err;
	}
	extra = fgetc(fp);
	fclose(fp);

	if (extra != EOF) {
		LOG_ERR("Credential file exceeds %zu bytes: %s", sizeof(out->data) - 1, path);
		return -EFBIG;
	}
	if (n == 0) {
		LOG_ERR("Credential file is empty: %s", path);
		return -EINVAL;
	}

	out->data[n] = '\0';
	out->len = n + 1;
	return 0;
}

static int register_tag_credentials(sec_tag_t tag)
{
	int ret;

	if (!creds_loaded) {
		return -ENOENT;
	}

	(void)tls_credential_delete(tag, TLS_CREDENTIAL_CA_CERTIFICATE);
	(void)tls_credential_delete(tag, TLS_CREDENTIAL_PUBLIC_CERTIFICATE);
	(void)tls_credential_delete(tag, TLS_CREDENTIAL_PRIVATE_KEY);

	ret = tls_credential_add(tag, TLS_CREDENTIAL_CA_CERTIFICATE, ca_root_pem.data,
				 ca_root_pem.len);
	if (ret == 0) {
		ret = tls_credential_add(tag, TLS_CREDENTIAL_PUBLIC_CERTIFICATE,
					 device_chain_pem.data, device_chain_pem.len);
	}
	if (ret == 0) {
		ret = tls_credential_add(tag, TLS_CREDENTIAL_PRIVATE_KEY, device_key_pem.data,
					 device_key_pem.len);
	}
	if (ret < 0) {
		LOG_ERR("Failed to register TLS credentials on tag %d (%d)", tag, ret);
	}
	return ret;
}

static int load_lwm2m_credentials(struct lwm2m_ctx *ctx)
{
	return register_tag_credentials(ctx->tls_tag);
}

static int sim_set_socketoptions(struct lwm2m_ctx *ctx)
{
	int ret = lwm2m_set_default_sockopt(ctx);

	if (ret < 0 || !ctx->use_dtls) {
		return ret;
	}

	if (tls_server_name_override[0] != '\0') {
		int verify = ZSOCK_TLS_PEER_VERIFY_REQUIRED;

		ret = zsock_setsockopt(ctx->sock_fd, ZSOCK_SOL_TLS, ZSOCK_TLS_HOSTNAME,
				       tls_server_name_override,
				       strlen(tls_server_name_override) + 1);
		if (ret < 0) {
			ret = -errno;
			LOG_ERR("Failed to set TLS_HOSTNAME override '%s' (%d)",
				tls_server_name_override, ret);
			return ret;
		}
		ret = zsock_setsockopt(ctx->sock_fd, ZSOCK_SOL_TLS, ZSOCK_TLS_PEER_VERIFY,
				       &verify, sizeof(verify));
		if (ret < 0) {
			ret = -errno;
			LOG_ERR("Failed to set TLS_PEER_VERIFY_REQUIRED (%d)", ret);
			return ret;
		}
	} else if (ctx->desthostname == NULL) {
		LOG_ERR("DTLS requires a hostname URI or %s (refusing unverified IP address)",
			TLS_SERVER_NAME_ENV);
		return -EINVAL;
	}

	return 0;
}

int app_credentials_init(struct lwm2m_ctx *ctx)
{
	const char *cert_dir = getenv(CERT_DIR_ENV);
	const char *sni = getenv(TLS_SERVER_NAME_ENV);
	int ret;

	if (cert_dir == NULL || cert_dir[0] == '\0') {
		LOG_ERR("%s is not set; required for DTLS X.509 credentials", CERT_DIR_ENV);
		return -ENOENT;
	}

	tls_server_name_override[0] = '\0';
	if (sni != NULL && sni[0] != '\0') {
		size_t sni_len = strlen(sni);

		if (sni_len >= sizeof(tls_server_name_override)) {
			LOG_ERR("%s exceeds %zu bytes", TLS_SERVER_NAME_ENV,
				sizeof(tls_server_name_override) - 1);
			return -ENAMETOOLONG;
		}
		memcpy(tls_server_name_override, sni, sni_len + 1);
		LOG_INF("Using TLS server name override: %s", tls_server_name_override);
	}

	ret = read_pem_file(cert_dir, CA_ROOT_FILENAME, &ca_root_pem);
	if (ret < 0) {
		return ret;
	}
	ret = read_pem_file(cert_dir, DEVICE_CHAIN_FILENAME, &device_chain_pem);
	if (ret < 0) {
		return ret;
	}
	ret = read_pem_file(cert_dir, DEVICE_KEY_FILENAME, &device_key_pem);
	if (ret < 0) {
		return ret;
	}

	creds_loaded = true;
	ctx->tls_tag = CONFIG_SIM_TLS_TAG;
	ctx->load_credentials = load_lwm2m_credentials;
	ctx->set_socketoptions = sim_set_socketoptions;

	ret = register_tag_credentials(CONFIG_SIM_TLS_TAG);
	if (ret < 0) {
		return ret;
	}
	ret = register_tag_credentials(CONFIG_SIM_FOTA_TLS_TAG);
	if (ret < 0) {
		return ret;
	}

	LOG_INF("Loaded X.509 credentials from %s", cert_dir);
	return 0;
}
