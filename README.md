# esp-uart

Bridge UART (GPIO 0 & 1, 115200 baud) to telnet (tcp 23) with ring buffer.

- ESP32 C3 Super Mini.
- TXS0108E level shift.

```c
#define WIFI_SSID "wifi"
#define WIFI_PASS "pass"
```

```bash
idf.py clean build flash monitor
```
