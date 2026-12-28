/*
 * Copyright (c) 2017 Linaro Limited
 * Copyright (c) 2017-2019 Foundries.io
 * Copyright (c) 2026 Jonas Remmert
 *
 * SPDX-License-Identifier: Apache-2.0
 */

#include <errno.h>
#include <stdio.h>
#include <string.h>

#include <zephyr/kernel.h>
#include <zephyr/logging/log.h>
#include <zephyr/logging/log_ctrl.h>
#include <zephyr/net/conn_mgr_connectivity.h>
#include <zephyr/net/conn_mgr_monitor.h>
#include <zephyr/net/lwm2m.h>
#include <zephyr/net/net_if.h>
#include <zephyr/random/random.h>
#include <zephyr/sys/util.h>
#if defined(CONFIG_ARCH_POSIX)
#include <posix_board_if.h>
#endif

#include "app.h"

LOG_MODULE_REGISTER(sim_main, LOG_LEVEL_INF);

#if defined(CONFIG_LWM2M_DTLS_SUPPORT)
static const char sim_cap_marker[] __attribute__((used)) = "FN_FLEETSIM_CAP_DTLS=1";
#else
static const char sim_cap_marker[] __attribute__((used)) = "FN_FLEETSIM_CAP_NOSEC=1";
#endif

#define L4_EVENT_MASK (NET_EVENT_L4_CONNECTED | NET_EVENT_L4_DISCONNECTED)

static struct lwm2m_ctx client_ctx;
static struct net_mgmt_event_callback l4_cb;

static void rd_client_event(struct lwm2m_ctx *client, enum lwm2m_rd_client_event event)
{
	ARG_UNUSED(client);

	switch (event) {
	case LWM2M_RD_CLIENT_EVENT_REGISTRATION_COMPLETE:
		LOG_INF("Registration complete");
		fota_on_registration_complete();
		break;
	case LWM2M_RD_CLIENT_EVENT_REG_UPDATE_COMPLETE:
		LOG_INF("Registration update complete");
		break;
	case LWM2M_RD_CLIENT_EVENT_REGISTRATION_FAILURE:
	case LWM2M_RD_CLIENT_EVENT_REG_TIMEOUT:
		LOG_WRN("Registration failed");
		break;
	case LWM2M_RD_CLIENT_EVENT_DEREGISTER:
		LOG_INF("Registration deregistered");
		break;
	case LWM2M_RD_CLIENT_EVENT_DISCONNECT:
		LOG_INF("Registration disconnected");
		break;
	case LWM2M_RD_CLIENT_EVENT_NETWORK_ERROR:
		LOG_ERR("Network error");
		break;
	default:
		LOG_DBG("RD client event %d", event);
		break;
	}
}

static void observe_cb(enum lwm2m_observe_event event, struct lwm2m_obj_path *path,
		       void *user_data)
{
	char buf[LWM2M_MAX_PATH_STR_SIZE];

	ARG_UNUSED(user_data);

	switch (event) {
	case LWM2M_OBSERVE_EVENT_OBSERVER_ADDED:
		LOG_INF("Observer added for %s", lwm2m_path_log_buf(buf, path));
		break;
	case LWM2M_OBSERVE_EVENT_OBSERVER_REMOVED:
		LOG_INF("Observer removed for %s", lwm2m_path_log_buf(buf, path));
		break;
	case LWM2M_OBSERVE_EVENT_NOTIFY_TIMEOUT:
		LOG_INF("Notify timeout for %s, trying registration update",
			lwm2m_path_log_buf(buf, path));
		lwm2m_rd_client_update();
		break;
	default:
		break;
	}
}

static void l4_event_handler(struct net_mgmt_event_callback *cb, uint64_t event,
			     struct net_if *iface)
{
	ARG_UNUSED(cb);
	ARG_UNUSED(iface);

	if (event == NET_EVENT_L4_CONNECTED) {
		LOG_INF("Network up");
		lwm2m_engine_resume();
	} else if (event == NET_EVENT_L4_DISCONNECTED) {
		LOG_INF("Network down");
		lwm2m_engine_pause();
	}
}

int app_lwm2m_start(const char *endpoint, uint32_t rng_skip)
{
	uint32_t draws = rng_skip > 0U ? rng_skip : (k_uptime_get_32() & 0x3FU);
	int ret;

	ret = device_set_serial_from_endpoint(endpoint);
	if (ret < 0) {
		LOG_WRN("Failed to set serial from endpoint '%s' (%d)", endpoint, ret);
	}

	for (uint32_t i = 0; i < draws; i++) {
		(void)sys_rand32_get();
	}

	return lwm2m_rd_client_start(&client_ctx, endpoint, 0, rd_client_event, observe_cb);
}

static int security_obj_init(void)
{
	lwm2m_set_string(&LWM2M_OBJ(0, 0, 0), CONFIG_SIM_SERVER_URI);
	/* Security mode 2: X.509 Certificate; 3: NoSec */
	lwm2m_set_u8(&LWM2M_OBJ(0, 0, 2), IS_ENABLED(CONFIG_LWM2M_DTLS_SUPPORT) ? 2 : 3);
	lwm2m_set_u16(&LWM2M_OBJ(0, 0, 10), CONFIG_LWM2M_SERVER_DEFAULT_SSID);
	lwm2m_set_u16(&LWM2M_OBJ(1, 0, 0), CONFIG_LWM2M_SERVER_DEFAULT_SSID);
	return 0;
}

static int network_init(void)
{
	struct net_if *iface = net_if_get_default();
	int ret;

	if (iface == NULL) {
		return -ENODEV;
	}

	net_mgmt_init_event_callback(&l4_cb, l4_event_handler, L4_EVENT_MASK);
	net_mgmt_add_event_callback(&l4_cb);

	ret = net_if_up(iface);
	if (ret < 0 && ret != -EALREADY) {
		return ret;
	}

	ret = conn_mgr_if_connect(iface);
	if (ret == -ENOTSUP || ret == -EALREADY) {
		return 0;
	}
	return ret;
}

int main(void)
{
	int ret;

	ret = network_init();
	if (ret < 0) {
		LOG_ERR("Network init failed (%d)", ret);
		return ret;
	}

	ret = security_obj_init();
	if (ret == 0) {
		ret = device_obj_init();
	}
	if (ret == 0) {
		ret = sensors_obj_init();
	}
	if (ret == 0) {
		ret = fota_obj_init();
	}
	if (ret < 0) {
		LOG_ERR("LwM2M object setup failed (%d)", ret);
		return ret;
	}

#if defined(CONFIG_LWM2M_DTLS_SUPPORT)
	ret = app_credentials_init(&client_ctx);
	if (ret < 0) {
		LOG_ERR("DTLS credential init failed (%d)", ret);
		LOG_PANIC();
		fflush(stdout);
#if defined(CONFIG_ARCH_POSIX)
		posix_exit(1);
#else
		return ret;
#endif
	}
#endif

	if (IS_ENABLED(CONFIG_SIM_AUTOSTART)) {
		ret = app_lwm2m_start(CONFIG_SIM_ENDPOINT_ID, 0U);
		if (ret < 0) {
			LOG_ERR("RD client start failed (%d)", ret);
			return ret;
		}
	}

	LOG_INF("Capabilities: %s", sim_cap_marker);
	LOG_INF("Client initialized");
	return 0;
}
