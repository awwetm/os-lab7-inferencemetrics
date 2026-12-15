# OS Lab 7 — Варіант 7: InferenceMetrics

Локальна багатопроцесна служба моніторингу телеметрії AI-застосунків (Windows, C++17, Win32 API + Winsock2).

## Архітектура та IPC
- **Процеси (5+ PID одночасно):** `MetricsServer`, `Aggregator`, 3 клієнти (`A`, `B`, `C`).
- **IPC #1 (Клієнти ↔ MetricsServer):** TCP loopback (`127.0.0.1`, порт з аргументу `--port`, за замовчуванням `50707`).
- **IPC #2 (MetricsServer ↔ Aggregator):** два анонімні канали Win32 (`CreatePipe` + `CreateProcessW` із перенаправленням `stdin`/`stdout`).

## Зовнішній протокол (TCP)
Кодування UTF-8/ASCII, розділювач `;`, завершення `\n` (LF; `\r` перед `\n` відкидається).
Ліміти: запит до `512` байтів, відповідь/подія до `4096` байтів включно з LF.

- Запит: `REQ;<request_id>;<client_id>;<OP>;<arg1>;...`
- Успіх: `RES;<request_id>;OK;<data1>;...`
- Помилка: `RES;<request_id>;ERR;<error_code>`
- Push-подія: `EVT;SLOW;<id>;<model>;<ms>`

### Операції
| Команда | Аргументи | Опис |
| :--- | :--- | :--- |
| `HELLO` | — | Прив'язує `client_id` (`A`, `B`, `C`, `L1..L10`) до з'єднання. Повторний активний ID → `ERR;CONFLICT`. |
| `PROBE` | `token` | Перевірка обох IPC без зміни прикладного стану. Повертає `OK;<token>`. |
| `OBS` | `id;model;ms;tokens;status` | `model` ∈ `{M1, M2}`, `ms` ∈ `[1..100000]`, `tokens` ∈ `[0..100000]`, `status` ∈ `{OK, ERR}`. Повторний `id` → `ERR;DUPLICATE`. |
| `STATS` | `model` | Повертає `total;ok;err;mean_ms;tokens` (`mean_ms` — ціла частина середнього успішних або `NA`). |
| `SUB_ALERT` | `M1\|M2\|ALL` | Підписка на push-подію `EVT;SLOW;<id>;<model>;<ms>` для успішних (`OK`) запитів із `ms >= 300`. |
| `QUIT` | — | Коректне завершення сеансу клієнта. |

### Коди помилок
`BAD_REQUEST`, `UNKNOWN_OP`, `NOT_FOUND`, `CONFLICT`, `BAD_STATE`, `DUPLICATE`, `HELPER_ERROR`, `BUSY`.

## Внутрішній протокол (Win32 Pipe: Server ↔ Aggregator)
- `PROBE;<token>\n` → `ACK;<token>\n`
- `OBS;<id>;<model>;<ms>;<tokens>;<status>\n` → `OK;SLOW\n` | `OK;NORMAL\n` | `ERR;<error_code>\n`
- `STATS;<model>\n` → `OK;<total>;<ok>;<err>;<mean_ms>;<tokens>\n` | `ERR;<error_code>\n`
- `END\n` → `ACK;END\n` (збереження `inference_metrics.csv` та вихід)

## Розподіл відповідальності в команді
- **Учасник 1 (`awwetm`):** `README.md`, `common/protocol.hpp`, `server.cpp` (TCP-сервер, потоки, підписки, pipe до Aggregator, CPU/RAM метрики), тести T3/T5/T6.
- **Учасник 2:** `aggregator.cpp`, `client.cpp` (інтерактивний клієнт + бенчмарк T7), тести T1/T2/T4/T7.