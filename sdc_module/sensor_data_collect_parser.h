#pragma once

#include <stdio.h>
#include <string.h>

#include "pd_log.h"
#include "sensor_data_collect/sensor_data_collect_public.h"

#ifdef __cplusplus
extern "C" {
#endif

/*
 * if config is null remove the existed file.
 */
void sdc_set_target_info(sdc_config_s *config);
int  sdc_get_target_info(sdc_config_s *config);

#ifdef __cplusplus
}
#endif
