# K8s Control Plane MQTT Agent

Agent monitorujący zdarzenia z API Kubernetes i wysyłający je w formacie JSON do zewnętrznego brokera MQTT.
Zoptymalizowany pod kątem działania na architekturze ARM64 (K3s na Raspberry Pi).

## Wymagania
- Środowisko uruchomieniowe: Kubernetes / K3s
- Broker: RabbitMQ (z wtyczką MQTT), Mosquitto lub EMQX

## Konfiguracja (Zmienne środowiskowe)
- `MQTT_BROKER` - adres serwera (np. `tcp://100.92.5.77:1883`)
- `CLUSTER_ID` - identyfikator węzła dodawany do tematu MQTT
- `KUBECONFIG` - ścieżka do autoryzacji (domyślnie InClusterConfig lub `~/.kube/config`)

## Architektura projektu

```text
edge-k8s-platform/
├── centralized_agent/         # Osobny program agenta Etapu I (współpracujący z dispatcherem: CFP, ACK/RES)
├── distributed_agent/         # Osobny program agenta Etapu II DRAB (zdecentralizowana tablica aukcyjna, bez dispatchera)
├── pkg/
│   ├── protocol/              # Wspólny protokół komunikacyjny (DTO, stałe, tematy MQTT, handler HTTP /submit)
│   ├── mqttutil/              # Wspólna konfiguracja połączeń i publikacji MQTT
│   └── envutil/               # Wspólne wczytywanie zmiennych środowiskowych
├── internal/                  # Wspólne wewnętrzne komponenty obu agentów K8s (zależne od k8s.io)
│   ├── config/                # Wspólna konfiguracja bazowa i parametry funkcji celu / okna Laplace'a
│   ├── model/                 # Modele wewnętrzne agenta (ClusterResources, ReservationTracker, ExecutionTracker)
│   ├── objective/             # Wymienne funkcje celu agenta (reliability, legacy + wstrzykiwanie własnych)
│   └── k8s/                   # Integracja z Kubernetes API (client, metrics-server, cache, pod executor)
├── dispatcher/                # Niezależny moduł licytatora
│   ├── go.mod                
│   ├── dispatcher.go          # Centralny serwer HTTP/MQTT rozstrzygający licytacje
│   └── strategy/              # Wymienne strategie licytatora (fallback ranking, re-auction)
├── tools/configgen/           # Generator konfiguracji wdrożenia z pliku YAML/JSON (deploy/config.example.yaml)
├── bench/                     # Generator obciążenia i benchmarki B1–B6 (oba tryby)
└── tests/                     # Integracyjny zestaw testowy (agent centralny; drab_test.go dla agentów rozproszonych)
```

### Przepływ działania systemu i protokół dwufazowy (Two-Phase Dispatch)
1. **Zgłoszenie zadania**: Klient wysyła `TaskCFP` przez HTTP `/submit` lub MQTT `clusterless/requests/submit`.
2. **Zapytanie ofertowe (`clusterless/auction/cfp`)**:
   - Dispatcher ogłasza aukcję. Agenci na klastrach sprawdzają stan wolnych zasobów i cache'u obrazu, publikując oferty `BidPayload` na `clusterless/auction/bids`.
3. **Wybór kandydata i protokół ACK / RES (`clusterless/execute/<CLUSTER_ID>` oraz `clusterless/auction/ack`)**:
   - Licytator typuje zwycięzcę według `Score` (opis niżej) i przesyła mu zadanie.
   - Wytypowany agent w sekcji krytycznej ponownie weryfikuje dostępność zasobów (`tryAcceptAndReserve`):
     - **Akceptacja (`ACK`)**: Klaster rezerwuje zasoby w `ReservationTracker`, wysyła `AckPayload{Status: "ACK"}` i uruchamia jednorazowy Pod.
     - **Rezygnacja (`RES`)**: W przypadku wygrania kilku aukcji równolegle i braku miejsca na kolejne zadanie, klaster natychmiast odsyła `AckPayload{Status: "RES", Reason: "..."}` bez blokowania zasobów.
4. **Wymienne strategie licytatora (cel badawczy)**:
   - **`fallback` (`RankingFallbackStrategy`, domyślna)**: Licytator generuje ranking ofert. W razie rezygnacji klastra natychmiast przekazuje zadanie kolejnemu kandydatowi z posortowanej listy.
   - **`reauction` (`ReauctionStrategy`)**: W razie rezygnacji licytator restartuje licytację (nowy CFP), dzięki czemu pobiera świeże oferty uwzględniające już nowe obciążenie klastrów.
   - Strategia jest wybierana przy uruchomieniu aplikacji i pozostaje stała w czasie jej działania. Konfiguracja odbywa się przez flagę startową CLI `-strategy` (np. `go run ./dispatcher -strategy=reauction`) lub zmienną środowiskową `DISPATCHER_STRATEGY=fallback|reauction`.
5. **Wynik zadania (`clusterless/results`)**: Po zakończeniu Poda agent zwalnia rezerwację i publikuje `TaskResult`.

### Wymienne funkcje celu (`internal/objective`) i `Success Rate`

Funkcja celu jest wydzielona w pakiecie `internal/objective` (typ `objective.Func`). Każdy agent utrzymuje w pamięci okno przesuwne ostatnich $N$ zadań (`ExecutionTracker` w `internal/model/history.go`) i liczy niezawodność z wygładzaniem Laplace'a:

```text
SuccessRate = (s + alpha) / (n + alpha + beta)
```

Domyślnie `alpha = 1`, `beta = 0`, więc nowy klaster (puste okno) startuje z maksymalnym `SuccessRate = 1`. Wartość spada dopiero po porażkach: do `1/2` po pierwszej, a do `1/(N+1)` przy pełnym oknie samych porażek. Klaster bez porażek zostaje na `1`.

`SuccessRate` obniżają zarówno zadania niewykonane poprawnie (`Failed`, `Timeout`, `FailedToCreate`), jak i zadania nieprzyjęte pomimo złożenia najlepszej oferty (rezygnacja `RES` oraz rozłączenie z brokerem MQTT po wysłaniu najlepszej oferty).

Wbudowane funkcje celu (przełączane w `deploy/config.yaml` przez `agent.scoring.objective` lub zmienną `OBJECTIVE_FUNCTION`):
- **`reliability` (domyślna)**: znormalizowana kombinacja liniowa zasobów, obrazu, statycznej jakości połączenia z brokerem (`LinkQuality`: `0=wired`, `1=wifi`, `2=unstable`) i `SuccessRate`:
  ```text
  BaseNorm = (w_cpu * cpu + w_mem * mem + w_img * cached + w_link * linkFactor) / (w_cpu + w_mem + w_img + w_link)
  Score    = Scale * ((1 - w_sr) * BaseNorm + w_sr * SuccessRate)
  ```
- **`legacy`**: pierwotny wzór oparty wyłącznie na zasobach i cache'u obrazu (`Scale * (w_cpu * cpu + w_mem * mem + w_img * cached)`).

Własną funkcję celu można wstrzyknąć bezpośrednio w kodzie Go opcją konstruktora `WithObjective(fn)` (w `centralized_agent` i `distributed_agent`). Wszystkie wagi, rozmiar okna $N$ oraz stałe Laplace'a są konfigurowalne w `deploy/config.example.yaml` i `tools/configgen`.

## Wdrożenie fizyczne (ARM64)
Repozytorium zawiera gotową paczkę `rpi-agent-deploy.tar.gz` (binarka + usługa systemd).

1. Pobierz i rozpakuj archiwum na Raspberry Pi.
2. Nadaj uprawnienia do wykonywania: `chmod +x agent`.
3. Dostosuj zmienne środowiskowe w pliku `k8s-mqtt-agent.service`.
4. Skopiuj plik usługi do `/etc/systemd/system/`.
5. Uruchom i włącz autostart: `sudo systemctl enable --now k8s-mqtt-agent`.