/*
 * Copyright (c) 2026 Jonas Remmert
 *
 * SPDX-License-Identifier: Apache-2.0
 */

#include <string.h>

#include <zephyr/kernel.h>
#include <zephyr/logging/log.h>
#include <zephyr/net/lwm2m.h>
#include <zephyr/sys/atomic.h>

#include "app.h"

LOG_MODULE_REGISTER(sim_sensors, LOG_LEVEL_INF);

static atomic_t local_sensor_write = ATOMIC_INIT(0);

#define SENSOR_VALUE_RID 5700
#define MIN_RANGE_RID 5603
#define MAX_RANGE_RID 5604
#define SENSOR_UNITS_RID 5701

struct sensor_obj {
	uint16_t obj_id;
	const char *units;
	double initial;
	double min_range;
	double max_range;
};

static struct sensor_obj sensors[] = {
	{IPSO_OBJECT_TEMP_SENSOR_ID, "Celsius", 20.0, -40.0, 125.0},
	{IPSO_OBJECT_HUMIDITY_SENSOR_ID, "%RH", 50.0, 0.0, 100.0},
};

static void telemetry_send_cb(enum lwm2m_send_status status)
{
	switch (status) {
	case LWM2M_SEND_STATUS_SUCCESS:
		LOG_INF("Telemetry send ack");
		break;
	case LWM2M_SEND_STATUS_FAILURE:
		LOG_WRN("Telemetry send rejected");
		break;
	case LWM2M_SEND_STATUS_TIMEOUT:
		LOG_WRN("Telemetry send timeout");
		break;
	default:
		LOG_WRN("Telemetry send status=%d", status);
		break;
	}
}

int sensors_update_and_send(double temp, double humidity)
{
	struct lwm2m_ctx *ctx = lwm2m_rd_client_ctx();
	const struct lwm2m_obj_path paths[] = {
		LWM2M_OBJ(IPSO_OBJECT_TEMP_SENSOR_ID, 0, SENSOR_VALUE_RID),
		LWM2M_OBJ(IPSO_OBJECT_HUMIDITY_SENSOR_ID, 0, SENSOR_VALUE_RID),
	};
	int ret;

	atomic_inc(&local_sensor_write);
	lwm2m_registry_lock();
	ret = lwm2m_set_f64(&paths[0], temp);
	if (ret == 0) {
		ret = lwm2m_set_f64(&paths[1], humidity);
	}
	lwm2m_registry_unlock();
	atomic_dec(&local_sensor_write);

	if (ret < 0) {
		return ret;
	}
	if (ctx == NULL) {
		return -ENOTCONN;
	}

	return lwm2m_send_cb(ctx, paths, ARRAY_SIZE(paths), telemetry_send_cb);
}

static int sensor_validate_cb(uint16_t obj_inst_id, uint16_t res_id, uint16_t res_inst_id,
			      uint8_t *data, uint16_t data_len, bool last_block, size_t total_size,
			      size_t offset)
{
	ARG_UNUSED(obj_inst_id);
	ARG_UNUSED(res_id);
	ARG_UNUSED(res_inst_id);
	ARG_UNUSED(data);
	ARG_UNUSED(data_len);
	ARG_UNUSED(last_block);
	ARG_UNUSED(total_size);
	ARG_UNUSED(offset);

	if (atomic_get(&local_sensor_write) > 0) {
		return 0;
	}
	return sim_fault_check_coap_error();
}

int sensors_obj_init(void)
{
	ARRAY_FOR_EACH_PTR(sensors, s) {
		int ret = lwm2m_create_object_inst(&LWM2M_OBJ(s->obj_id, 0));

		if (ret < 0) {
			LOG_ERR("Cannot create object %u (%d)", s->obj_id, ret);
			return ret;
		}

		lwm2m_set_res_buf(&LWM2M_OBJ(s->obj_id, 0, SENSOR_UNITS_RID), (void *)s->units,
				  strlen(s->units) + 1, strlen(s->units) + 1,
				  LWM2M_RES_DATA_FLAG_RO);
		lwm2m_set_f64(&LWM2M_OBJ(s->obj_id, 0, MIN_RANGE_RID), s->min_range);
		lwm2m_set_f64(&LWM2M_OBJ(s->obj_id, 0, MAX_RANGE_RID), s->max_range);
		lwm2m_set_f64(&LWM2M_OBJ(s->obj_id, 0, SENSOR_VALUE_RID), s->initial);
		(void)lwm2m_register_validate_callback(&LWM2M_OBJ(s->obj_id, 0, SENSOR_VALUE_RID),
						       sensor_validate_cb);
	}

	return 0;
}
