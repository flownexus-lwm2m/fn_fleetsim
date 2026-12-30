/*
 * Copyright (c) 2026 Jonas Remmert
 *
 * SPDX-License-Identifier: Apache-2.0
 */

#include <errno.h>

#include <zephyr/kernel.h>
#include <zephyr/logging/log.h>

#include "app.h"

LOG_MODULE_REGISTER(sim_faults, LOG_LEVEL_INF);

static K_MUTEX_DEFINE(fault_mutex);
static struct sim_fault_state fault_state;
/* Takes the value of a rejected write, so that the stored value does not change */
static uint8_t rejected_write[256];

void sim_fault_set_fota_stall(uint32_t abort_after_ms)
{
	k_mutex_lock(&fault_mutex, K_FOREVER);
	fault_state.fota_stall = true;
	fault_state.fota_stall_abort_ms = abort_after_ms;
	k_mutex_unlock(&fault_mutex);
	LOG_INF("Firmware fault enabled: fota-stall abort_after_ms=%u", abort_after_ms);
}

void sim_fault_set_fota_corrupt(void)
{
	k_mutex_lock(&fault_mutex, K_FOREVER);
	fault_state.fota_corrupt = true;
	k_mutex_unlock(&fault_mutex);
	LOG_INF("Firmware fault enabled: fota-corrupt");
}

void sim_fault_set_fota_rollback(void)
{
	k_mutex_lock(&fault_mutex, K_FOREVER);
	fault_state.fota_rollback = true;
	k_mutex_unlock(&fault_mutex);
	LOG_INF("Firmware fault enabled: fota-rollback");
}

int sim_fault_set_coap_error(uint16_t code)
{
	if (code != 500U && code != 501U && code != 503U) {
		return -EINVAL;
	}

	k_mutex_lock(&fault_mutex, K_FOREVER);
	fault_state.coap_error_code = code;
	k_mutex_unlock(&fault_mutex);
	LOG_INF("Firmware fault enabled: coap-error code=%u", code);
	return 0;
}

void sim_fault_clear_all(void)
{
	k_mutex_lock(&fault_mutex, K_FOREVER);
	fault_state.fota_stall = false;
	fault_state.fota_stall_abort_ms = 0;
	fault_state.fota_corrupt = false;
	fault_state.fota_rollback = false;
	fault_state.coap_error_code = 0;
	k_mutex_unlock(&fault_mutex);
	LOG_INF("Firmware faults cleared");
}

void sim_fault_get_state(struct sim_fault_state *out)
{
	k_mutex_lock(&fault_mutex, K_FOREVER);
	*out = fault_state;
	k_mutex_unlock(&fault_mutex);
}

int sim_fault_check_coap_error(void)
{
	uint16_t code;

	k_mutex_lock(&fault_mutex, K_FOREVER);
	code = fault_state.coap_error_code;
	k_mutex_unlock(&fault_mutex);

	if (code == 500U) {
		LOG_WRN("CoAP fault triggered code=500");
		return -EIO;
	}
	if (code == 501U) {
		LOG_WRN("CoAP fault triggered code=501");
		return -ENOTSUP;
	}
	if (code == 503U) {
		LOG_WRN("CoAP fault triggered code=503");
		return -EBUSY;
	}
	return 0;
}

void *sim_fault_divert_write(void *stored, size_t *data_len)
{
	bool reject;

	k_mutex_lock(&fault_mutex, K_FOREVER);
	reject = fault_state.coap_error_code != 0U;
	k_mutex_unlock(&fault_mutex);

	if (!reject) {
		return stored;
	}
	*data_len = sizeof(rejected_write);
	return rejected_write;
}

int sim_fault_check_diverted_write(const uint8_t *data)
{
	int ret;

	if (data != rejected_write) {
		return 0;
	}
	ret = sim_fault_check_coap_error();
	return ret < 0 ? ret : -EIO;
}
