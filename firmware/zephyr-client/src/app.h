/*
 * Copyright (c) 2026 Jonas Remmert
 *
 * SPDX-License-Identifier: Apache-2.0
 */

#ifndef FN_FLEETSIM_APP_H_
#define FN_FLEETSIM_APP_H_

#include <stdint.h>

#define SIM_FW_VER_MAX_LEN 64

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

struct lwm2m_ctx;

int app_lwm2m_start(const char *endpoint, uint32_t rng_skip);
int app_credentials_init(struct lwm2m_ctx *ctx);

#endif /* FN_FLEETSIM_APP_H_ */
