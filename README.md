# oclink-client — хаб, dl и клиент для oclink

Клиент и серверная часть стека **oclink**: удалённое управление компьютерами
**OpenComputers** через «белый» IP.

```
[комп OpenComputers] --HTTPS long-poll--> [hub (rm)] <--WebSocket-- [oclink на ПК]
        ^ скачивание агента с dl                                        |
                                                             консоль, файлы, экран
                                                             localhost:<рандом> (NDJSON)
                                                             localhost:7779 (REST + MCP)
```

Агент для самого компьютера (Lua, один файл) — отдельный репозиторий:
**[oclink-agent](https://github.com/sdevtadmin/oclink-agent)**.

В интернет-карте OpenComputers нет вебсокетов (только HTTP-запросы и сырой TCP),
поэтому агент ходит на хаб HTTPS long-poll'ом, а для клиента хаб — обычный
WS-сервер. Один хаб обслуживает сколько угодно компов и клиентов.

## Что умеет клиент

* `ls` — машины токена (online/offline), `attach` — консоль на комп;
* интерактивный shell на удалённом компе: команды, точный вывод, stdin, Ctrl+C;
* файлы: `put`/`get`, листинг, чтение/запись кусками (бинарники тоже);
* `shot` — снимок игрового экрана (PNG или ANSI truecolor прямо в терминал);
* `type` — печать в игровой терминал (clipboard + Enter), `lua` — выполнить код;
* на каждую подключённую машину — `localhost:<случайный порт>` с NDJSON;
* `127.0.0.1:7779` — REST + **MCP** для всех машин всех локальных клиентов:
  первый клиент занимает порт, остальные шлют ему машины по локальной шине, при
  смерти главного порт мгновенно переходит следующему.

## Сборка

Нужен Go 1.26+.

```
go build ./...

CGO_ENABLED=0 GOOS=linux   GOARCH=amd64 go build -o dist/oclink-linux-amd64   ./cmd/oclink
CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go build -o dist/oclink-windows-amd64 ./cmd/oclink
```

Тесты (хаб, эмулятор агента, клиент, MCP, эндпоинты, выборы 7779):

```
go test ./...
```

## Развёртывание хаба и dl на своём IP (без домена и Cloudflare)

VDS с белым IP и двумя открытыми портами — этого достаточно.

```bash
# на сервере (root):
bash deploy/install-vds.sh        # hub на 0.0.0.0:7778, dl на 0.0.0.0:7780
```

Скрипт поставит systemd-юниты, попробует открыть порты в ufw/firewalld и
напечатает строку установки для компа. Порт можно сменить:
`HUB_PORT=40001 DL_PORT=40002 bash deploy/install-vds.sh`.

Дальше на компьютере OpenComputers:

```
wget -fq http://IP:7780/oclink.lua oclink.lua ; oclink.lua <токен> http://IP:7778
```

Клиент на ПК:

```
oclink ls     --hub http://IP:7778 <токен>
oclink attach --hub http://IP:7778 <токен> <uid>
```

В режиме «просто IP» трафик идёт по HTTP без TLS — токены видны в сети. Для TLS
поднимите домен через Cloudflare-туннель: `deploy/deploy.sh` создаёт туннель,
ingress и DNS через API, юнит-шаблон — `deploy/oclink-cloudflared.service.example`.

## Клиент

```
oclink ls    [--hub URL] <токен>                        машины этого токена
oclink attach [--hub URL] [--port N] [--no-endpoint] [--no-7779] [--api-token T]
             <токен> <uid> [<токен> <uid> ...]           консоль + эндпоинт + 7779
oclink serve [--hub URL] [--api-token T] <токен> <uid> [...]   то же без консоли
oclink exec  [--hub URL] [--cwd DIR] [--timeout СЕК] <токен> <uid> -- <команда>
oclink shot  [--hub URL] [-a] [-o файл.png] <токен> <uid>
oclink put   [--hub URL] <токен> <uid> <здесь> <там>
oclink get   [--hub URL] <токен> <uid> <там> [здесь]
oclink token                                            случайный токен
oclink doctor <токен> <uid>                             самодиагностика
```

`--hub` принимает `http(s)://host:port` (сам добавит `/ws`), `ws://host:port/ws`
или `wss://...`. По умолчанию `wss://rm.sdevt.bond/ws` (или `OCLINK_HUB`).

В консоли `attach` всё, что без `:`, уходит в shell компьютера; локальные команды:
`:shot`, `:put`, `:get`, `:ls`, `:exec`, `:lua`, `:type`, `:info`, `:ping`,
`:reboot`, `:upgrade`, `exit`.

## Эндпоинт машины (NDJSON)

Один TCP-порт на машину (`127.0.0.1:<случайный>`, фиксируется `--port`), один JSON
на строку:

```
{"i":"r1","m":"exec","a":{"c":"ls /home"}}      запрос
{"i":"r1","t":"out","s":"o","d":"<base64>"}     поток stdout/stderr
{"i":"r1","t":"res","ok":true,"r":{"c":0}}      итог
```

Методы: `exec`, `shell` (+`in`/`close`), `ls`, `stat`, `rm`, `mv`, `mkdir`,
`wopen`/`wchunk`/`wclose`, `read`, `shot`, `type`, `lua`, `ping`, `info`, `reboot`,
`upgrade`, `interrupt`. Детали — в `internal/proto/proto.go`.

## 7779 — REST + MCP

* `GET /api/machines` — все машины всех клиентов этого ПК;
* `POST /api/<инструмент>` — JSON-аргументы, JSON-ответ (`GET /api` — список);
* `POST /mcp` — MCP (streamable HTTP, JSON-ответы); для ZCode/Claude:
  `{"url":"http://127.0.0.1:7779/mcp"}`.

Инструменты: `list_machines`, `machine_info`, `exec`, `shell_open`, `shell_write`,
`shell_read`, `shell_close`, `list_dir`, `read_file`, `write_file`, `remove`,
`move`, `mkdir`, `screenshot`, `screen_text`, `type_text`, `run_lua`, `reboot`.

`token` можно не указывать, если uid уже известен клиентам — токен берётся из
локального реестра.

## hub/dl

```
oclink hub --listen 127.0.0.1:7778 --state /var/lib/oclink   # rm
oclink dl  --listen 127.0.0.1:7780 --dir /srv/oclink/dl      # dl
```

* `GET /oc/poll?wait=25&max=32768` — long-poll агента (`wait` ≤ 30 с);
* `POST /oc/send` — команда агенту (всегда 204; агент забирает её поллингом,
  чтобы два потока не переставляли куски файла);
* `POST /oc/forget?uid=...` — удалить запись машины (с токеном);
* `GET /ws` — клиенты; `GET /healthz` — здоровье.

Регистрация машин — TOFU: первый агент с парой (uid, токен) создаёт запись,
хранятся только sha256 токена (`machines.json`, 0600). Сломанный/выключенный комп
остаётся **offline**, запись не удаляется.

systemd-юниты — в `deploy/`.

## Структура

```
cmd/oclink/         CLI (hub, dl, ls, attach, serve, exec, shot, put, get, doctor)
cmd/ocsim/          эмулятор агента OpenComputers для тестов
internal/hub/       хаб: long-poll агентов, WS клиентов, реестр машин
internal/client/    клиент: связь, операции, консоль, эндпоинты, 7779, MCP
internal/proto/     протокол (NDJSON, поля, валидация)
internal/shot/      рендер экрана (PNG, ANSI)
internal/lineedit/  построчный редактор для консоли
internal/ocsim/     симулятор агента
deploy/             systemd-юниты и скрипты развёртывания
```

## Лицензия

MIT — см. [LICENSE](LICENSE).
