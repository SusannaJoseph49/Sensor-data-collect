#pragma once

#include "sensor_data_collect_parser.h"

#ifdef __cplusplus
extern "C" {
#endif

int sdc_connect_wifi(char *target_ssid, char *target_pwd);
int sdc_start_softap(char *target_ssid, char *target_pwd);

#ifdef __cplusplus
}
#endif
