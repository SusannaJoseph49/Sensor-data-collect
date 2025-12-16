#pragma once

#ifdef __cplusplus
extern "C" {
#endif // __cplusplus

#ifdef CONFIG_AIFW_SENSOR_DATA_COLLECT
int command_sdc_sample(int argc, char *argv[]);
int command_sdc_test_mode(int argc, char *argv[]);
#endif

#ifdef __cplusplus
}
#endif // __cplusplus
