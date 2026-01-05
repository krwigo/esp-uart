#include <string.h>
#include <errno.h>
#include "freertos/FreeRTOS.h"
#include "freertos/task.h"
#include "freertos/semphr.h"

#include "driver/uart.h"
#include "driver/gpio.h"

#include "esp_event.h"
#include "esp_netif.h"
#include "esp_wifi.h"
#include "esp_log.h"
#include "esp_timer.h"
#include "nvs_flash.h"

#include "lwip/sockets.h"
#define UART_PORT UART_NUM_1
#define UART_TX_GPIO GPIO_NUM_1
#define UART_RX_GPIO GPIO_NUM_0
#define UART_BAUD_RATE 115200
#define UART_DRIVER_RX_BUF_SIZE 4096
#define UART_DRIVER_TX_BUF_SIZE 1024
#define UART_READ_CHUNK 256

#define RING_BUFFER_SIZE 8192

#define TCP_PORT 23

#define LED_GPIO GPIO_NUM_8
#define LED_BLINK_MS 50

#define WIFI_SSID "ChinaUnicom-E4DA"
#define WIFI_PASS "zhaogongkou102"

static const char *TAG = "uartbridge";

typedef struct {
    uint8_t *data;
    size_t size;
    size_t head;
    size_t tail;
    size_t count;
} ring_buffer_t;

static uint8_t ring_storage[RING_BUFFER_SIZE];
static ring_buffer_t ring_buffer;
static SemaphoreHandle_t ring_mutex;
static SemaphoreHandle_t client_mutex;
static int client_sock = -1;
static bool wifi_connected = false;
static esp_timer_handle_t led_timer;

static void ring_buffer_init(ring_buffer_t *rb)
{
    rb->data = ring_storage;
    rb->size = RING_BUFFER_SIZE;
    rb->head = 0;
    rb->tail = 0;
    rb->count = 0;
}

static void ring_buffer_write(ring_buffer_t *rb, const uint8_t *data, size_t len)
{
    xSemaphoreTake(ring_mutex, portMAX_DELAY);
    for (size_t i = 0; i < len; ++i) {
        if (rb->count == rb->size) {
            rb->tail = (rb->tail + 1) % rb->size;
            rb->count--;
        }
        rb->data[rb->head] = data[i];
        rb->head = (rb->head + 1) % rb->size;
        rb->count++;
    }
    xSemaphoreGive(ring_mutex);
}

static size_t ring_buffer_read(ring_buffer_t *rb, uint8_t *dst, size_t len)
{
    size_t n = 0;

    xSemaphoreTake(ring_mutex, portMAX_DELAY);
    while (n < len && rb->count > 0) {
        dst[n++] = rb->data[rb->tail];
        rb->tail = (rb->tail + 1) % rb->size;
        rb->count--;
    }
    xSemaphoreGive(ring_mutex);

    return n;
}

static int get_client_sock(void)
{
    int sock;

    xSemaphoreTake(client_mutex, portMAX_DELAY);
    sock = client_sock;
    xSemaphoreGive(client_mutex);

    return sock;
}

static void set_client_sock(int sock)
{
    xSemaphoreTake(client_mutex, portMAX_DELAY);
    client_sock = sock;
    xSemaphoreGive(client_mutex);
}

static void close_client(int sock)
{
    bool should_close = false;

    xSemaphoreTake(client_mutex, portMAX_DELAY);
    if (client_sock == sock) {
        client_sock = -1;
        should_close = true;
    }
    xSemaphoreGive(client_mutex);

    if (should_close) {
        shutdown(sock, SHUT_RDWR);
        close(sock);
    }
}

static void led_set(bool on)
{
    gpio_set_level(LED_GPIO, on ? 0 : 1);
}

static void led_timer_cb(void *arg)
{
    (void)arg;
    if (wifi_connected) {
        gpio_set_level(LED_GPIO, 1);
    }
}

static void led_update_wifi(void)
{
    esp_timer_stop(led_timer);
    led_set(!wifi_connected);
}

static void led_uart_activity(void)
{
    if (!wifi_connected) {
        return;
    }
    gpio_set_level(LED_GPIO, 0);
    esp_timer_stop(led_timer);
    esp_timer_start_once(led_timer, LED_BLINK_MS * 1000);
}

static ssize_t send_all(int sock, const uint8_t *data, size_t len)
{
    size_t offset = 0;

    while (offset < len) {
        ssize_t sent = send(sock, data + offset, len - offset, 0);
        if (sent < 0) {
            if (errno == EINTR) {
                continue;
            }
            return (ssize_t)offset;
        }
        if (sent == 0) {
            return (ssize_t)offset;
        }
        offset += (size_t)sent;
    }

    return (ssize_t)offset;
}

static void flush_ring_to_socket(int sock)
{
    uint8_t temp[512];

    while (true) {
        size_t chunk = ring_buffer_read(&ring_buffer, temp, sizeof(temp));
        if (chunk == 0) {
            break;
        }
        ssize_t sent = send_all(sock, temp, chunk);
        if (sent < (ssize_t)chunk) {
            if (sent > 0) {
                ring_buffer_write(&ring_buffer, temp + (size_t)sent, chunk - (size_t)sent);
            } else {
                ring_buffer_write(&ring_buffer, temp, chunk);
            }
            close_client(sock);
            break;
        }
    }
}

static void uart_task(void *arg)
{
    (void)arg;
    uint8_t buf[UART_READ_CHUNK];

    while (true) {
        int len = uart_read_bytes(UART_PORT, buf, sizeof(buf), pdMS_TO_TICKS(100));
        if (len > 0) {
            size_t ulen = (size_t)len;
            led_uart_activity();
            int sock = get_client_sock();
            if (sock >= 0) {
                ssize_t sent = send_all(sock, buf, ulen);
                if (sent < (ssize_t)ulen) {
                    if (sent > 0) {
                        ring_buffer_write(&ring_buffer, buf + (size_t)sent, ulen - (size_t)sent);
                    } else {
                        ring_buffer_write(&ring_buffer, buf, ulen);
                    }
                    close_client(sock);
                }
            } else {
                ring_buffer_write(&ring_buffer, buf, ulen);
            }
        }
    }
}

static void tcp_server_task(void *arg)
{
    (void)arg;
    int listen_sock = socket(AF_INET, SOCK_STREAM, IPPROTO_IP);
    if (listen_sock < 0) {
        ESP_LOGE(TAG, "Failed to create socket: errno %d", errno);
        vTaskDelete(NULL);
        return;
    }

    int opt = 1;
    setsockopt(listen_sock, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    struct sockaddr_in addr;
    addr.sin_family = AF_INET;
    addr.sin_port = htons(TCP_PORT);
    addr.sin_addr.s_addr = htonl(INADDR_ANY);

    if (bind(listen_sock, (struct sockaddr *)&addr, sizeof(addr)) != 0) {
        ESP_LOGE(TAG, "Socket bind failed: errno %d", errno);
        close(listen_sock);
        vTaskDelete(NULL);
        return;
    }

    if (listen(listen_sock, 1) != 0) {
        ESP_LOGE(TAG, "Socket listen failed: errno %d", errno);
        close(listen_sock);
        vTaskDelete(NULL);
        return;
    }

    while (true) {
        fd_set readset;
        FD_ZERO(&readset);
        FD_SET(listen_sock, &readset);

        int max_fd = listen_sock;
        int sock = get_client_sock();
        if (sock >= 0) {
            FD_SET(sock, &readset);
            if (sock > max_fd) {
                max_fd = sock;
            }
        }

        struct timeval tv = {
            .tv_sec = 1,
            .tv_usec = 0,
        };

        int ready = select(max_fd + 1, &readset, NULL, NULL, &tv);
        if (ready < 0) {
            if (errno == EINTR) {
                continue;
            }
            ESP_LOGE(TAG, "select error: errno %d", errno);
            continue;
        }

        if (FD_ISSET(listen_sock, &readset)) {
            struct sockaddr_in source_addr;
            socklen_t addr_len = sizeof(source_addr);
            int new_sock = accept(listen_sock, (struct sockaddr *)&source_addr, &addr_len);
            if (new_sock >= 0) {
                int current = get_client_sock();
                if (current >= 0) {
                    close(new_sock);
                } else {
                    set_client_sock(new_sock);
                    flush_ring_to_socket(new_sock);
                }
            }
        }

        sock = get_client_sock();
        if (sock >= 0 && FD_ISSET(sock, &readset)) {
            uint8_t rx[256];
            ssize_t len = recv(sock, rx, sizeof(rx), 0);
            if (len > 0) {
                uart_write_bytes(UART_PORT, (const char *)rx, (size_t)len);
            } else {
                close_client(sock);
            }
        }
    }
}

static void wifi_event_handler(void *arg, esp_event_base_t event_base, int32_t event_id, void *event_data)
{
    (void)arg;
    (void)event_data;
    if (event_base == WIFI_EVENT && event_id == WIFI_EVENT_STA_START) {
        esp_wifi_connect();
        return;
    }

    if (event_base == WIFI_EVENT && event_id == WIFI_EVENT_STA_DISCONNECTED) {
        wifi_connected = false;
        led_update_wifi();
        esp_wifi_connect();
        return;
    }

    if (event_base == IP_EVENT && event_id == IP_EVENT_STA_GOT_IP) {
        wifi_connected = true;
        led_update_wifi();
        return;
    }
}

static void wifi_init(void)
{
    ESP_ERROR_CHECK(esp_netif_init());
    ESP_ERROR_CHECK(esp_event_loop_create_default());

    esp_netif_t *netif = esp_netif_create_default_wifi_sta();
    if (netif) {
        esp_netif_set_hostname(netif, "uartbridge");
    }

    wifi_init_config_t cfg = WIFI_INIT_CONFIG_DEFAULT();
    ESP_ERROR_CHECK(esp_wifi_init(&cfg));

    ESP_ERROR_CHECK(esp_event_handler_register(WIFI_EVENT, ESP_EVENT_ANY_ID, &wifi_event_handler, NULL));
    ESP_ERROR_CHECK(esp_event_handler_register(IP_EVENT, IP_EVENT_STA_GOT_IP, &wifi_event_handler, NULL));

    wifi_config_t wifi_config = {0};
    strncpy((char *)wifi_config.sta.ssid, WIFI_SSID, sizeof(wifi_config.sta.ssid));
    strncpy((char *)wifi_config.sta.password, WIFI_PASS, sizeof(wifi_config.sta.password));
    wifi_config.sta.ssid[sizeof(wifi_config.sta.ssid) - 1] = '\0';
    wifi_config.sta.password[sizeof(wifi_config.sta.password) - 1] = '\0';
    wifi_config.sta.threshold.authmode = WIFI_AUTH_OPEN;
    wifi_config.sta.pmf_cfg.capable = true;
    wifi_config.sta.pmf_cfg.required = false;

    ESP_ERROR_CHECK(esp_wifi_set_mode(WIFI_MODE_STA));
    ESP_ERROR_CHECK(esp_wifi_set_config(WIFI_IF_STA, &wifi_config));
    ESP_ERROR_CHECK(esp_wifi_start());
    ESP_ERROR_CHECK(esp_wifi_set_max_tx_power(34));
}

static void uart_init(void)
{
    uart_config_t uart_config = {
        .baud_rate = UART_BAUD_RATE,
        .data_bits = UART_DATA_8_BITS,
        .parity = UART_PARITY_DISABLE,
        .stop_bits = UART_STOP_BITS_1,
        .flow_ctrl = UART_HW_FLOWCTRL_DISABLE,
        .source_clk = UART_SCLK_DEFAULT,
    };

    ESP_ERROR_CHECK(uart_param_config(UART_PORT, &uart_config));
    ESP_ERROR_CHECK(uart_set_pin(UART_PORT, UART_TX_GPIO, UART_RX_GPIO, UART_PIN_NO_CHANGE, UART_PIN_NO_CHANGE));
    ESP_ERROR_CHECK(uart_driver_install(UART_PORT, UART_DRIVER_RX_BUF_SIZE, UART_DRIVER_TX_BUF_SIZE, 0, NULL, 0));
}

static void led_init(void)
{
    gpio_reset_pin(LED_GPIO);
    gpio_set_direction(LED_GPIO, GPIO_MODE_OUTPUT);
    led_set(true);

    esp_timer_create_args_t timer_args = {
        .callback = led_timer_cb,
        .arg = NULL,
        .dispatch_method = ESP_TIMER_TASK,
        .name = "led_timer",
    };

    ESP_ERROR_CHECK(esp_timer_create(&timer_args, &led_timer));
}

void app_main(void)
{
    ring_mutex = xSemaphoreCreateMutex();
    client_mutex = xSemaphoreCreateMutex();
    ring_buffer_init(&ring_buffer);

    led_init();
    uart_init();
    xTaskCreate(uart_task, "uart_task", 4096, NULL, 10, NULL);

    esp_err_t ret = nvs_flash_init();
    if (ret == ESP_ERR_NVS_NO_FREE_PAGES || ret == ESP_ERR_NVS_NEW_VERSION_FOUND) {
        ESP_ERROR_CHECK(nvs_flash_erase());
        ret = nvs_flash_init();
    }
    ESP_ERROR_CHECK(ret);

    wifi_init();

    xTaskCreate(tcp_server_task, "tcp_server", 6144, NULL, 9, NULL);
}
