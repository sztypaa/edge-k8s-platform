# Rozproszony Agent---

## Wdrożenie na infrastrukturze (VM + 2× Raspberry Pi)

| Maszyna | Adres IP | Rola w trybie DRAB |
| --- | --- | --- |
| `rpi1` (`raspberry`) | `192.168.1.100` | Klaster K3s + binarka `distributed_agent` (`CLUSTER_ID=rpi-1`, HTTP `:8080`) |
| `rpi2` (`raspberrypi`) | `192.168.1.110` | Klaster K3s + binarka `distributed_agent` (`CLUSTER_ID=rpi-2`, HTTP `:8080`) |
| `vm` (`main-kubernetes`) | `192.168.1.120` | Wyłącznie broker RabbitMQ (`1883`) – **`dispatcher` musi być wyłączony |


### Krok 1: Zatrzymaj `dispatcher` na VM (`192.168.1.120`)

Na maszynie wirtualnej zostaje sam RabbitMQ:

```bash
ssh main-kubernetes@192.168.1.120 "pkill -x dispatcher-bin || true"
```

Kroki 2–3 można też zrobić konfiguratorem: parametry ustawia się w `deploy/config.yaml`, a `go run ./tools/configgen`, `build.sh` i `deploy.sh` budują i wgrywają agentów (opis w `tools/configgen/README.md`).

### Krok 2: Zbuduj osobną binarkę `distributed_agent` (ARM64) i prześlij na oba Raspberry Pi

Na swoim komputerze (z katalogu `edge-k8s-platform`):

```bash
mkdir -p target
GOOS=linux GOARCH=arm64 go build -o target/distributed-agent ./distributed_agent

scp target/distributed-agent pi@192.168.1.100:/tmp/agent.new
scp target/distributed-agent pi@192.168.1.110:/tmp/agent.new
```

### Krok 3: Podmień binarkę i zrestartuj usługę `systemd` na obu Raspberry Pi

Poniższe polecenia  wykonaj na`pi@192.168.1.100` oraz `pi@192.168.1.110'.

```bash
sudo systemctl stop k8s-mqtt-agent.service
sudo rm -rf /etc/systemd/system/k8s-mqtt-agent.service.d
sudo mv -f /tmp/agent.new /home/pi/work/rpi-deploy/agent
sudo chmod +x /home/pi/work/rpi-deploy/agent
sudo systemctl daemon-reload
sudo systemctl restart k8s-mqtt-agent.service
```

### Krok 4: Zweryfikuj start w logach

Odczekaj ok. 1 sekundę (przy starcie agent wykonuje pierwszy odczyt metryk K3s przed połączeniem z MQTT) i sprawdź logi:

```bash
journalctl -u k8s-mqtt-agent.service -n 15 --no-pager
```

Prawidłowy start wypisze:

```text
[INFO] DRAB agent rpi-1 connected to MQTT broker, subscribing topics...
[INFO] DRAB agent rpi-1 listening for HTTP /submit on :8080
```


---

## Testy

Testy scenariuszy protokołu na symulowanej szynie MQTT (bez sprzętu):

```bash
go test -count=1 ./distributed_agent
```

`scenarios_test.go` sprawdza m.in. jednokrotne wykonanie każdego zadania przy losowych opóźnieniach wiadomości i różnych oknach czasowych, zdublowane dostarczenie wiadomości (QoS 1) i restart agenta. Test `TestClaimDelayedBeyondClaimWindowRunsOnce` pokazuje znane ograniczenie: gdy konkurencyjne `TASK_TAKEN` dotrze później niż `CLAIM_WINDOW`, zadanie wykona się na dwóch klastrach. Jest domyślnie pomijany, uruchamia się go z `DRAB_KNOWN_ISSUES=1`.

Testy na sprzęcie (agenci rozproszeni muszą działać, dispatcher nie jest potrzebny):

```bash
DRAB_AGENTS=http://192.168.1.100:8080,http://192.168.1.110:8080 \
MQTT_BROKER=tcp://192.168.1.120:1883 go test -count=1 -v -run DRAB ./tests
```

## Zmienne środowiskowe (`distributed_agent`)

Poświadczenia do brokera przekazywane są w URL `MQTT_BROKER` (w plikach jednostek `systemd` znak `%` należy podwajać, np. `%40` dla `@` zapisujemy jako `%%40`: `tcp://clusterless_admin:zaq1%%40WSX@192.168.1.120:1883`).

| Zmienna | Domyślnie | Opis |
| --- | --- | --- |
| `CLUSTER_ID` | `rpi-1` | Unikalny identyfikator klastra w federacji |
| `MQTT_BROKER` | `tcp://localhost:1883` | Adres brokera MQTT (wraz z `user:pass@` jeśli wymagane) |
| `KUBECONFIG` | `~/.kube/config` | Ścieżka do pliku kubeconfig (na RPi: `/etc/rancher/k3s/k3s.yaml`) |
| `K8S_NAMESPACE` | `default` | Namespace Kubernetesa dla uruchamianych Podów |
| `HTTP_ADDR` | `:8080` | Adres nasłuchiwania lokalnego serwera HTTP `POST /submit` |
| `ALLOW_LOCAL_EXECUTION` | `true` | Czy klaster przyjmujący HTTP `/submit` może sam licytować to zadanie (`false` wymusza offloading) |
| `BIDDING_WINDOW` | `250ms` | Czas zbierania ofert po `TASK_SUBMIT` |
| `REBID_WINDOW` | `150ms` | Okno stabilizacji po zwolnieniu zasobów dla zadania czekającego w kolejce |
| `CLAIM_WINDOW` | `100ms` | Okno detekcji kolizji równoczesnych `TASK_TAKEN` |
| `CLAIM_TIMEOUT` | `350ms` | Czas oczekiwania na `TASK_TAKEN` od lidera rankingu przed promocją kolejnej oferty |
| `QUEUE_TIMEOUT` | `15s` | Maksymalny czas oczekiwania zadania w kolejce `OPEN` |
| `EXECUTION_TIMEOUT` | `2m` | Limit czasu wykonania Poda funkcyjnego |
| `LEASE_GRACE` | `5s` | Zapas ponad `EXECUTION_TIMEOUT` przed uznaniem wykonawcy za utraconego |
| `MAX_ATTEMPTS` | `3` | Maksymalna liczba prób uruchomienia zadania po wygaśnięciu dzierżawy |
| `TOMBSTONE_TTL` | `5m` | Czas pamiętania zakończonych `TaskID` dla deduplikacji |
| `BOARD_TICK` | `25ms` | Rozdzielczość zegara pętli `boardLoop` |
| `METRICS_REFRESH_INTERVAL` | `1s` | Interwał odświeżania w tle snapshotu węzłów i metryk K3s |
| `LOCAL_IMAGE_CACHE_TTL` | `30s` | Czas optymistycznego pamiętania świeżo pobranego obrazu po wykonaniu Poda |
