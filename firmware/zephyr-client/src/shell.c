/*
 * Copyright (c) 2026 Jonas Remmert
 *
 * SPDX-License-Identifier: Apache-2.0
 */

#include <errno.h>
#include <math.h>
#include <stdlib.h>
#include <string.h>

#include <zephyr/net/conn_mgr_connectivity.h>
#include <zephyr/net/lwm2m.h>
#include <zephyr/net/net_if.h>
#include <zephyr/shell/shell.h>

#include "app.h"

static int cmd_start(const struct shell *sh, size_t argc, char **argv)
{
	const char *endpoint = argc > 1 ? argv[1] : CONFIG_SIM_ENDPOINT_ID;
	uint32_t rng_skip = 0;
	int ret = 0;

	if (argc > 2) {
		ret = lwm2m_set_string(&LWM2M_OBJ(0, 0, 0), argv[2]);
	}
	if (ret == 0 && argc > 3) {
		char *end;
		unsigned long value = strtoul(argv[3], &end, 10);

		if (end == argv[3] || *end != '\0' || value > 1024U) {
			shell_error(sh, "invalid rng_skip: %s", argv[3]);
			return -EINVAL;
		}
		rng_skip = (uint32_t)value;
	}
	if (ret == 0) {
		ret = app_lwm2m_start(endpoint, rng_skip);
	}
	if (ret < 0) {
		shell_error(sh, "start failed: %d", ret);
	}
	return ret;
}

static int cmd_net_up(const struct shell *sh, size_t argc, char **argv)
{
	struct net_if *iface = net_if_get_default();
	int ret;

	ARG_UNUSED(argc);
	ARG_UNUSED(argv);

	if (iface == NULL) {
		shell_error(sh, "no default network interface");
		return -ENODEV;
	}

	ret = conn_mgr_if_connect(iface);
	if (ret < 0) {
		shell_error(sh, "net up failed: %d", ret);
	}
	return ret;
}

static int cmd_net_down(const struct shell *sh, size_t argc, char **argv)
{
	struct net_if *iface = net_if_get_default();
	int ret;

	ARG_UNUSED(argc);
	ARG_UNUSED(argv);

	if (iface == NULL) {
		shell_error(sh, "no default network interface");
		return -ENODEV;
	}

	ret = conn_mgr_if_disconnect(iface);
	if (ret < 0) {
		shell_error(sh, "net down failed: %d", ret);
	}
	return ret;
}

static int cmd_version(const struct shell *sh, size_t argc, char **argv)
{
	ARG_UNUSED(argc);
	ARG_UNUSED(argv);

	shell_print(sh, "%s", device_get_firmware_version());
	return 0;
}

static int parse_double(const char *arg, double *out)
{
	char *end;
	double val = strtod(arg, &end);

	if (end == arg || *end != '\0' || !isfinite(val)) {
		return -EINVAL;
	}
	*out = val;
	return 0;
}

static int cmd_telemetry(const struct shell *sh, size_t argc, char **argv)
{
	double temp;
	double humidity;
	int ret;

	ARG_UNUSED(argc);

	if (parse_double(argv[1], &temp) < 0 || parse_double(argv[2], &humidity) < 0) {
		shell_error(sh, "invalid telemetry values: %s %s", argv[1], argv[2]);
		return -EINVAL;
	}

	ret = sensors_update_and_send(temp, humidity);
	if (ret < 0) {
		shell_error(sh, "telemetry send failed: %d", ret);
	}
	return ret;
}

static int fota_cmd(const struct shell *sh, const char *arg, unsigned long max,
		    int (*set)(uint8_t))
{
	char *end;
	unsigned long value = strtoul(arg, &end, 10);
	int ret;

	if (end == arg || *end != '\0' || value > max) {
		shell_error(sh, "invalid value: %s", arg);
		return -EINVAL;
	}

	ret = set((uint8_t)value);
	if (ret < 0) {
		shell_error(sh, "report failed: %d", ret);
	}
	return ret;
}

static int cmd_fota_state(const struct shell *sh, size_t argc, char **argv)
{
	ARG_UNUSED(argc);
	return fota_cmd(sh, argv[1], STATE_UPDATING, fota_set_state);
}

static int cmd_fota_result(const struct shell *sh, size_t argc, char **argv)
{
	ARG_UNUSED(argc);
	return fota_cmd(sh, argv[1], RESULT_UNSUP_PROTO, fota_set_result);
}

static int cmd_fota_report(const struct shell *sh, size_t argc, char **argv)
{
	char *end_s;
	char *end_r;
	unsigned long state = strtoul(argv[1], &end_s, 10);
	unsigned long result = strtoul(argv[2], &end_r, 10);
	int ret;

	ARG_UNUSED(argc);

	if (end_s == argv[1] || *end_s != '\0' || state > STATE_UPDATING ||
	    end_r == argv[2] || *end_r != '\0' || result > RESULT_UNSUP_PROTO) {
		shell_error(sh, "invalid state/result: %s %s", argv[1], argv[2]);
		return -EINVAL;
	}

	ret = fota_report_state_result((uint8_t)state, (uint8_t)result);
	if (ret < 0) {
		shell_error(sh, "report failed: %d", ret);
	}
	return ret;
}

SHELL_STATIC_SUBCMD_SET_CREATE(sub_net,
	SHELL_CMD_ARG(up, NULL, "Connect the default network interface", cmd_net_up, 1, 0),
	SHELL_CMD_ARG(down, NULL, "Disconnect the default network interface", cmd_net_down, 1, 0),
	SHELL_SUBCMD_SET_END);

SHELL_STATIC_SUBCMD_SET_CREATE(sub_fota,
	SHELL_CMD_ARG(state, NULL, "state <0-3>\nSet and send Firmware Update state 5/0/3",
		      cmd_fota_state, 2, 0),
	SHELL_CMD_ARG(result, NULL, "result <0-9>\nSet and send update result 5/0/5",
		      cmd_fota_result, 2, 0),
	SHELL_CMD_ARG(report, NULL,
		      "report <state 0-3> <result 0-9>\nSet and send 5/0/3 and 5/0/5 together",
		      cmd_fota_report, 3, 0),
	SHELL_SUBCMD_SET_END);

static int cmd_fault_fota_stall(const struct shell *sh, size_t argc, char **argv)
{
	uint32_t abort_after_ms = 0;

	if (argc > 1) {
		char *end;
		unsigned long val = strtoul(argv[1], &end, 10);

		if (end == argv[1] || *end != '\0' || val > 3600000UL) {
			shell_error(sh, "invalid abort_after_ms: %s", argv[1]);
			return -EINVAL;
		}
		abort_after_ms = (uint32_t)val;
	}

	sim_fault_set_fota_stall(abort_after_ms);
	shell_print(sh, "fota-stall enabled (abort_after_ms=%u)", abort_after_ms);
	return 0;
}

static int cmd_fault_fota_corrupt(const struct shell *sh, size_t argc, char **argv)
{
	ARG_UNUSED(argc);
	ARG_UNUSED(argv);

	sim_fault_set_fota_corrupt();
	shell_print(sh, "fota-corrupt enabled");
	return 0;
}

static int cmd_fault_fota_rollback(const struct shell *sh, size_t argc, char **argv)
{
	ARG_UNUSED(argc);
	ARG_UNUSED(argv);

	sim_fault_set_fota_rollback();
	shell_print(sh, "fota-rollback enabled");
	return 0;
}

static int cmd_fault_coap_error(const struct shell *sh, size_t argc, char **argv)
{
	char *end;
	unsigned long code = strtoul(argv[1], &end, 10);
	int ret;

	ARG_UNUSED(argc);

	if (end == argv[1] || *end != '\0' || (code != 500UL && code != 501UL && code != 503UL)) {
		shell_error(sh, "invalid coap error code: %s (expected 500, 501, or 503)", argv[1]);
		return -EINVAL;
	}

	ret = sim_fault_set_coap_error((uint16_t)code);
	if (ret == 0) {
		shell_print(sh, "coap-error enabled (code=%lu)", code);
	}
	return ret;
}

static int cmd_fault_clear(const struct shell *sh, size_t argc, char **argv)
{
	ARG_UNUSED(argc);
	ARG_UNUSED(argv);

	sim_fault_clear_all();
	shell_print(sh, "faults cleared");
	return 0;
}

static int cmd_fault_status(const struct shell *sh, size_t argc, char **argv)
{
	struct sim_fault_state fs;
	bool any = false;

	ARG_UNUSED(argc);
	ARG_UNUSED(argv);

	sim_fault_get_state(&fs);
	if (fs.fota_stall) {
		shell_print(sh, "fota-stall abort_after_ms=%u", fs.fota_stall_abort_ms);
		any = true;
	}
	if (fs.fota_corrupt) {
		shell_print(sh, "fota-corrupt");
		any = true;
	}
	if (fs.fota_rollback) {
		shell_print(sh, "fota-rollback");
		any = true;
	}
	if (fs.coap_error_code != 0U) {
		shell_print(sh, "coap-error code=%u", fs.coap_error_code);
		any = true;
	}
	if (!any) {
		shell_print(sh, "none");
	}
	return 0;
}

SHELL_STATIC_SUBCMD_SET_CREATE(sub_fault,
	SHELL_CMD_ARG(fota-stall, NULL,
		      "fota-stall [abort_after_ms]\nStall FOTA download (0=indefinite, >0=abort with result=4)",
		      cmd_fault_fota_stall, 1, 1),
	SHELL_CMD_ARG(fota-corrupt, NULL,
		      "Fail FOTA integrity verification with RESULT_INTEGRITY_FAILED (5)",
		      cmd_fault_fota_corrupt, 1, 0),
	SHELL_CMD_ARG(fota-rollback, NULL,
		      "Boot into new FOTA version, then roll back to old version with result=8",
		      cmd_fault_fota_rollback, 1, 0),
	SHELL_CMD_ARG(coap-error, NULL,
		      "coap-error <500|501|503>\nReturn CoAP 5.00/5.01/5.00 on execute/write callbacks",
		      cmd_fault_coap_error, 2, 0),
	SHELL_CMD_ARG(clear, NULL, "Clear all active firmware faults", cmd_fault_clear, 1, 0),
	SHELL_CMD_ARG(status, NULL, "Show active firmware faults", cmd_fault_status, 1, 0),
	SHELL_SUBCMD_SET_END);

SHELL_STATIC_SUBCMD_SET_CREATE(sub_sim,
	SHELL_CMD_ARG(start, NULL,
		      "start [endpoint [server_uri [rng_skip]]]\nStart the LwM2M RD client",
		      cmd_start, 1, 3),
	SHELL_CMD(net, &sub_net, "Simulate network loss and recovery", NULL),
	SHELL_CMD_ARG(version, NULL, "Print current simulated firmware version (3/0/3)",
		      cmd_version, 1, 0),
	SHELL_CMD_ARG(telemetry, NULL,
		      "telemetry <temp> <humidity>\nWrite 3303/0/5700 & 3304/0/5700 and send both",
		      cmd_telemetry, 3, 0),
	SHELL_CMD(fota, &sub_fota, "Firmware Update helpers", NULL),
	SHELL_CMD(fault, &sub_fault, "Inject firmware and FOTA faults", NULL),
	SHELL_SUBCMD_SET_END);

SHELL_CMD_REGISTER(sim, &sub_sim, "Simulator client commands", NULL);
