/*
 * Copyright (c) 2017 Linaro Limited
 * Copyright (c) 2017-2019 Foundries.io
 * Copyright (c) 2026 Jonas Remmert
 *
 * SPDX-License-Identifier: Apache-2.0
 */

#include <errno.h>
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include <zephyr/kernel.h>
#include <zephyr/logging/log.h>
#include <zephyr/logging/log_ctrl.h>
#include <zephyr/net/lwm2m.h>
#if defined(CONFIG_ARCH_POSIX)
#include <posix_board_if.h>
#else
#include <zephyr/sys/reboot.h>
#endif

#include "app.h"

LOG_MODULE_REGISTER(sim_device, LOG_LEVEL_INF);

#define MANUFACTURER "fn_fleetsim"
#define MODEL_NUMBER "FleetSim Client"
#define HARDWARE_VER "1.0.0"
#define MODEL_NUMBER_ENV "FN_FLEETSIM_MODEL_NUMBER"
#define HW_VERSION_ENV "FN_FLEETSIM_HW_VERSION"

static uint8_t bat_level = 95;
static uint8_t bat_status = LWM2M_DEVICE_BATTERY_STATUS_CHARGING;
static uint8_t pwr_src = LWM2M_DEVICE_PWR_SRC_TYPE_USB;
static int pwr_mv = 5000;
static int pwr_ma = 900;
static int mem_free = 15;
static int mem_total = 25;
static char model_number[64] = MODEL_NUMBER;
static char hardware_ver[32] = HARDWARE_VER;
static char serial_num[32] = "000000001";
static char utc_offset[16] = "+00:00";
static char firmware_ver[SIM_FW_VER_MAX_LEN] = CONFIG_SIM_FIRMWARE_VERSION;

static void device_reboot_work_handler(struct k_work *work)
{
	ARG_UNUSED(work);

	LOG_INF("Device reboot requested");
	LOG_PANIC();
	fflush(stdout);
#if defined(CONFIG_ARCH_POSIX)
	posix_exit(0);
#else
	sys_reboot(SYS_REBOOT_COLD);
#endif
}

static K_WORK_DELAYABLE_DEFINE(device_reboot_work, device_reboot_work_handler);

static int reboot_cb(uint16_t obj_inst_id, uint8_t *args, uint16_t args_len)
{
	int ferr;

	ARG_UNUSED(obj_inst_id);
	ARG_UNUSED(args);
	ARG_UNUSED(args_len);

	ferr = sim_fault_check_coap_error();
	if (ferr < 0) {
		return ferr;
	}

	LOG_INF("execute 3/0/4 (reboot)");
	k_work_reschedule(&device_reboot_work, K_MSEC(200));
	return 0;
}

static int factory_default_cb(uint16_t obj_inst_id, uint8_t *args, uint16_t args_len)
{
	ARG_UNUSED(obj_inst_id);
	ARG_UNUSED(args);
	ARG_UNUSED(args_len);

	LOG_INF("execute 3/0/5 (factory default)");
	return 0;
}

static void *utc_offset_pre_write_cb(uint16_t obj_inst_id, uint16_t res_id, uint16_t res_inst_id,
				     size_t *data_len)
{
	ARG_UNUSED(obj_inst_id);
	ARG_UNUSED(res_id);
	ARG_UNUSED(res_inst_id);

	return sim_fault_divert_write(utc_offset, data_len);
}

/* The engine also records the length of a rejected write */
static void *utc_offset_read_cb(uint16_t obj_inst_id, uint16_t res_id, uint16_t res_inst_id,
				size_t *data_len)
{
	ARG_UNUSED(obj_inst_id);
	ARG_UNUSED(res_id);
	ARG_UNUSED(res_inst_id);

	*data_len = strlen(utc_offset) + 1;
	return utc_offset;
}

static int utc_offset_cb(uint16_t obj_inst_id, uint16_t res_id, uint16_t res_inst_id,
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

	LOG_INF("write 3/0/14=%.*s", data_len, (char *)data);
	return 0;
}

static void set_ro_string(const struct lwm2m_obj_path *path, const char *value, uint16_t len)
{
	lwm2m_set_res_buf(path, (void *)value, len, len, LWM2M_RES_DATA_FLAG_RO);
}

const char *device_get_firmware_version(void)
{
	return firmware_ver;
}

int device_set_firmware_version(const char *version)
{
	size_t len;

	if (version == NULL || version[0] == '\0') {
		return -EINVAL;
	}

	len = strlen(version);
	if (len >= sizeof(firmware_ver)) {
		return -ENAMETOOLONG;
	}

	return lwm2m_set_string(&LWM2M_OBJ(LWM2M_OBJECT_DEVICE_ID, 0, 3), version);
}

int device_set_serial_from_endpoint(const char *endpoint)
{
	uint64_t hash = 14695981039346656037ULL;
	char buf[sizeof(serial_num)];

	if (endpoint == NULL || endpoint[0] == '\0') {
		return -EINVAL;
	}

	for (const unsigned char *p = (const unsigned char *)endpoint; *p != '\0'; p++) {
		hash ^= (uint64_t)*p;
		hash *= 1099511628211ULL;
	}

	snprintf(buf, sizeof(buf), "SN-%016" PRIx64, hash);
	return lwm2m_set_string(&LWM2M_OBJ(LWM2M_OBJECT_DEVICE_ID, 0, 2), buf);
}

int device_obj_init(void)
{
	const char *env_model = getenv(MODEL_NUMBER_ENV);
	const char *env_hw = getenv(HW_VERSION_ENV);

	if (env_model != NULL && env_model[0] != '\0') {
		snprintf(model_number, sizeof(model_number), "%s", env_model);
	}
	if (env_hw != NULL && env_hw[0] != '\0') {
		snprintf(hardware_ver, sizeof(hardware_ver), "%s", env_hw);
	}

	set_ro_string(&LWM2M_OBJ(3, 0, 0), MANUFACTURER, sizeof(MANUFACTURER));
	set_ro_string(&LWM2M_OBJ(3, 0, 1), model_number, strlen(model_number) + 1);
	lwm2m_set_res_buf(&LWM2M_OBJ(3, 0, 2), serial_num, sizeof(serial_num),
			  strlen(serial_num) + 1, 0);
	set_ro_string(&LWM2M_OBJ(3, 0, 17), CONFIG_BOARD, sizeof(CONFIG_BOARD));
	set_ro_string(&LWM2M_OBJ(3, 0, 18), hardware_ver, strlen(hardware_ver) + 1);

	lwm2m_register_exec_callback(&LWM2M_OBJ(3, 0, 4), reboot_cb);
	lwm2m_register_exec_callback(&LWM2M_OBJ(3, 0, 5), factory_default_cb);

	lwm2m_create_res_inst(&LWM2M_OBJ(3, 0, 6, 0));
	lwm2m_set_res_buf(&LWM2M_OBJ(3, 0, 6, 0), &pwr_src, sizeof(pwr_src), sizeof(pwr_src), 0);
	lwm2m_create_res_inst(&LWM2M_OBJ(3, 0, 7, 0));
	lwm2m_set_res_buf(&LWM2M_OBJ(3, 0, 7, 0), &pwr_mv, sizeof(pwr_mv), sizeof(pwr_mv), 0);
	lwm2m_create_res_inst(&LWM2M_OBJ(3, 0, 8, 0));
	lwm2m_set_res_buf(&LWM2M_OBJ(3, 0, 8, 0), &pwr_ma, sizeof(pwr_ma), sizeof(pwr_ma), 0);

	lwm2m_set_res_buf(&LWM2M_OBJ(3, 0, 9), &bat_level, sizeof(bat_level), sizeof(bat_level), 0);
	lwm2m_set_res_buf(&LWM2M_OBJ(3, 0, 10), &mem_free, sizeof(mem_free), sizeof(mem_free), 0);
	lwm2m_set_res_buf(&LWM2M_OBJ(3, 0, 20), &bat_status, sizeof(bat_status),
			  sizeof(bat_status), 0);
	lwm2m_set_res_buf(&LWM2M_OBJ(3, 0, 21), &mem_total, sizeof(mem_total), sizeof(mem_total),
			  0);

	lwm2m_set_res_buf(&LWM2M_OBJ(3, 0, 3), firmware_ver, sizeof(firmware_ver),
			  strlen(firmware_ver) + 1, 0);
	lwm2m_set_res_buf(&LWM2M_OBJ(3, 0, 14), utc_offset, sizeof(utc_offset),
			  strlen(utc_offset) + 1, 0);
	(void)lwm2m_register_pre_write_callback(&LWM2M_OBJ(3, 0, 14), utc_offset_pre_write_cb);
	(void)lwm2m_register_read_callback(&LWM2M_OBJ(3, 0, 14), utc_offset_read_cb);
	return lwm2m_register_post_write_callback(&LWM2M_OBJ(3, 0, 14), utc_offset_cb);
}
