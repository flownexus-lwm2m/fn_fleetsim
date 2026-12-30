/*
 * Copyright (c) 2026 Jonas Remmert
 *
 * SPDX-License-Identifier: Apache-2.0
 */

#ifndef FN_FLEETSIM_APP_H_
#define FN_FLEETSIM_APP_H_

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#define SIM_FW_VER_MAX_LEN 64

struct lwm2m_ctx;

struct sim_fault_state {
	bool fota_stall;
	uint32_t fota_stall_abort_ms;
	bool fota_corrupt;
	bool fota_rollback;
	uint16_t coap_error_code;
};

int device_obj_init(void);
const char *device_get_firmware_version(void);
int device_set_firmware_version(const char *version);
int device_set_serial_from_endpoint(const char *endpoint);

int sensors_obj_init(void);
int sensors_update_and_send(double temp, double humidity);

int fota_obj_init(void);
int fota_set_state(uint8_t state);
int fota_set_result(uint8_t result);
int fota_report_state_result(uint8_t state, uint8_t result);
void fota_on_registration_complete(void);

void sim_fault_set_fota_stall(uint32_t abort_after_ms);
void sim_fault_set_fota_corrupt(void);
void sim_fault_set_fota_rollback(void);
int sim_fault_set_coap_error(uint16_t code);
void sim_fault_clear_all(void);
void sim_fault_get_state(struct sim_fault_state *out);
int sim_fault_check_coap_error(void);
void *sim_fault_divert_write(void *stored, size_t *data_len);
int sim_fault_check_diverted_write(const uint8_t *data);

int app_lwm2m_start(const char *endpoint, uint32_t rng_skip);
int app_credentials_init(struct lwm2m_ctx *ctx);

#endif /* FN_FLEETSIM_APP_H_ */
