# Benchmarki

| Plik | Co robi |
| --- | --- |
| `loadgen/` | wysyła zlecenia przez HTTP do dispatchera albo po kolei do agentów rozproszonych (losowo w czasie, `-burst` naraz albo `-sequential` jedno po drugim; gdy agent nie odpowiada, zlecenie idzie do następnego) i podsłuchuje MQTT (oferty, wysłania zadania, ACK/RES, zdarzenia DRAB, liczba wszystkich wiadomości); wynik każdego zadania zapisuje do CSV, a na końcu wypisuje podsumowanie serii |
| `run_b1.sh` | B1 – zimny i ciepły start |
| `run_b2.sh` | B2 – wpływ wagi obrazu w funkcji celu |
| `run_b3.sh` | B3 – wiele zadań naraz: `fallback`, `reauction` i DRAB |
| `run_b4.sh` | B4 – narzut: ile wiadomości MQTT i jaki czas przydziału, system centralny kontra rozproszony |
| `run_b5.sh` | B5 – wpływ warunków sieci między klastrami (opóźnienie, jitter, utrata pakietów) i podwójne wykonania |
| `run_b6.sh` | B6 – awarie: odcięcie klastra od sieci, restart i wyłączenie agenta, wyłączenie dispatchera |
| `run_b7.sh` | B7 – funkcja celu `legacy` kontra `reliability`, gdy jeden klaster ma słabe łącze |
| `common.sh` | wspólne ustawienia skryptów |

## Po co te testy

| Test | Pytanie | Co się zmienia | Co mierzymy |
| --- | --- | --- | --- |
| B1 | ile kosztuje pobranie obrazu? | rozmiar obrazu, zimny i ciepły start | czas wykonania zadania |
| B2 | czy uwzględnianie obrazu przy wyborze klastra skraca czas odpowiedzi? | waga obrazu: 0, 0,1 i 0,4 (domyślna) | udział ciepłych startów, czas odpowiedzi |
| B3 | która wersja szybciej obsłuży więcej zadań, niż mieszczą klastry? | `fallback`, `reauction`, DRAB | czas ukończenia wszystkich zadań, wiadomości na zadanie |
| B4 | ile kosztuje rezygnacja z dispatchera? | wersja systemu i okno ofert dispatchera | wiadomości wysłane i dostarczone na zadanie, czas przydziału |
| B5 | przy jakim opóźnieniu między klastrami licytacja przestaje działać dobrze? | RTT od 0 do 200 ms | czas przydziału, podwójne wykonania, zadania czekające na koniec dzierżawy |
| B6 | co się dzieje z zadaniami przy awarii? | rodzaj awarii, wersja systemu | zadania zakończone wynikiem, czas odpowiedzi |
| B7 | czy `reliability` omija klaster ze słabym łączem? | funkcja celu | udział zadań na tym klastrze, czas odpowiedzi |

Wyniki sprzed grudnia 2026 (B1–B3) są z agentów bez kolejki i ze starszą funkcją celu, więc nie można ich porównywać z nowymi.

Skrypty uruchamia się na VM. Obrazy testowe są na Docker Hubie (`sztypaa/rpi-task`, arm64):

| Obraz | Rozmiar | Test |
| --- | --- | --- |
| `light` | 80 KB | B3–B7 |
| `size-50`, `size-100`, `size-250`, `size-500` | 52, 105, 262, 525 MB | B1 |
| `fn-a`, `fn-b`, `fn-c`, `fn-d` | po 105 MB, różne dane | B2 |

## Przygotowanie

1. Na swoim komputerze, z folderu nad `edge-k8s-platform`, wgraj kod na sprzęt:
   ```
   .\deploy_and_test.ps1 <hasło>
   ```
   Skrypt podmienia agenta na obu Raspberry, uruchamia dispatchera i puszcza testy. Wszystkie testy muszą przejść. Tak przygotowuje się Etap I, agentów rozproszonych opisuje następna sekcja.
2. Zaloguj się na VM i przejdź do wgranej kopii:
   ```
   ssh main-kubernetes@192.168.1.120
   cd ~/deploy/edge-k8s-platform
   ```
3. Ustaw zmienne:
   ```
   export TASK_CMD="<krótka komenda programu z obrazu, ok. 1–2 s>"
   export SSH_PASS="<hasło użytkownika pi>"
   ```
   `TASK_CMD` jest wymagane, bo przy pustej komendzie dispatcher wstawia `sh -c ...`, a w obrazach `rpi-task` nie ma `sh`. `SSH_PASS` jest potrzebne we wszystkich testach oprócz B4 (ssh i sudo na Raspberry).

B2, B3 (tryb rozproszony) i B7 same zmieniają ustawienia agentów: dopisują je w `/etc/k8s-mqtt-agent-bench.env`, restartują usługę, a na końcu, także po błędzie albo Ctrl+C, przywracają poprzednie. W trybie centralnym B3–B6 same uruchamiają dispatchera i na końcu zostawiają go z domyślnymi ustawieniami.

Wyniki zapisują się w `~/bench-results` na VM (poza `~/deploy`, więc kolejne wgranie kodu ich nie kasuje). Wiersze są dopisywane, więc kolejne uruchomienia trafiają do tego samego pliku.

## Maszyny wirtualne w laboratorium (lab-net-52)

VM-ki są amd64 i mają po 2 vCPU, więc potrzebne są inne obrazy i mniejsze żądania CPU. Na `edge-control`:

```
sudo podman login docker.io
REGISTRY=<login>/edge-task bash bench/build_images.sh    # raz, buduje i wysyła obrazy
REGISTRY=<login>/edge-task bash bench/run_lab.sh         # wszystkie testy trybu z bench.env
REGISTRY=<login>/edge-task bash bench/run_lab.sh 3 4     # tylko B3 i B4
```

Obrazy to `busybox` z plikiem losowych danych, `light` ma ok. 2 MB. `run_lab.sh` używa dwóch pierwszych klastrów z `config.yaml`, a agentów na pozostałych zatrzymuje, bo przy 12 klastrach zadania rozkładają się tak, że nie widać kolejki, wagi obrazu ani awarii jednego klastra. Tylko B4 jest powtarzany dla większej liczby klastrów (`SCALE="4 8 12"`). Na końcu, także po Ctrl+C, wszyscy agenci są uruchamiani z powrotem.

## Tryb rozproszony (Etap II, DRAB)

Te same skrypty działają z agentami rozproszonymi. Najpierw wgraj `distributed_agent` na oba Raspberry (opis w `distributed_agent/README.md`), potem ustaw na VM:

```
export MODE=distributed
```

Jeśli agenci zostali wgrani konfiguratorem (`tools/configgen`), te same ustawienia są w `deploy/generated/bench.env`:

```
set -a; . deploy/generated/bench.env; set +a
TASK_CMD="..." ./bench/run_b3.sh
```

Zlecenia trafiają wtedy na zmianę do agentów `http://<adres z WORKERS>:8080` (inny port: `AGENT_PORT`, inne adresy: `DISPATCHER=http://a:8080,http://b:8080`). Dispatcher nie jest potrzebny.

Wyniki trafiają do `~/bench-results/distributed`, osobno od wyników Etapu I (`~/bench-results`), a pliki CSV mają te same nazwy i kolumny.

Loadgen nie dopisuje wierszy do pliku CSV ze starszą listą kolumn (sprzed kolumny `completed`). Stare wyniki trzeba przenieść albo ustawić inny `RESULTS_DIR`.

## B1 – zimny i ciepły start

```
bash bench/run_b1.sh
```

Dla każdego obrazu z B1 (i `light` jako punktu odniesienia) skrypt usuwa obraz z obu Raspberry, uruchamia zadanie (zimny start, obraz musi się pobrać), a potem to samo zadanie drugi raz (ciepły start). Domyślnie 5 powtórzeń (`REPEAT=5`).

Przy ciepłym starcie licytacja powinna wybrać klaster, który ma już obraz. Kolumna `image_cached` to pokazuje.

Limit wykonania zadania w systemie to 2 min (`DefaultExecutionTimeout`), a `size-500` pobierał się na Raspberry ok. 106 s. Przy wolniejszym łączu zadanie skończy się statusem `Timeout`. W trybie rozproszonym warto wtedy ustawić w konfiguratorze `execution_timeout: 5m`.

## B2 – waga obrazu w funkcji celu

```
bash bench/run_b2.sh
```

Ten sam ciąg zadań jest wysyłany dla trzech wag obrazu (`WEIGHTS="0 0.1 0.4"`), po `REPEAT` (10) serii. Przed każdą serią skrypt usuwa obrazy `fn-*` z obu Raspberry, pobiera `fn-a` i `fn-b` na pierwsze, a `fn-c` i `fn-d` na drugie, i czeka minutę, aż Kubernetes zgłosi je w statusie węzłów. Potem wysyła `TASKS` (12) zadań, średnio co 5 s, popularniejsze obrazy częściej.

- Waga 0 to punkt odniesienia: klaster wybierany jest tylko według wolnego procesora i pamięci.
- Seria jest krótka celowo. Po pierwszym pobraniu obraz jest już na obu węzłach, więc w długiej serii ciepłych startów jest dużo przy każdej wadze i różnic nie widać.
- Używana jest funkcja `legacy` (procesor, pamięć, obraz), żeby jakość łącza i historia zadań nie wpływały na wybór.

Całość trwa ok. 1,5–2 godzin.

## B3 – wiele zadań naraz

```
bash bench/run_b3.sh
```

30 krótkich zadań (`TASKS`) wysłanych jednocześnie, po 1000m CPU, więc na jednym Raspberry mieszczą się 3, a reszta czeka w kolejce. Kolejka ma 120 s (`QUEUE_TIMEOUT`), żeby wszystkie zadania zdążyły się wykonać, i we wszystkich wersjach oferty są zbierane przez 250 ms (`BIDDING_WINDOW`). Wynikiem jest czas od wysłania zadań do zakończenia ostatniego i liczba wiadomości MQTT na zadanie. 5 powtórzeń (`REPEAT`).

Zadania są krótkie celowo. Przy długich o wyniku decyduje czas samego zadania i różnic między wersjami nie widać.

W trybie centralnym test robi serie dla `fallback` i `reauction`, w rozproszonym serię `drab`.

Jeśli węzły mają inną liczbę rdzeni niż 4, zmień `CPU`: zadanie w B2 powinno zajmować ok. 37% węzła (1500m), w B3–B5 ok. 25% (1000m, w B4 i B5 zmienna `BURST_CPU`), a w B6 i B7 ok. 19% (750m).

## B4 – narzut, system centralny kontra rozproszony

Ten sam test raz w Etapie I, raz w Etapie II. Między uruchomieniami trzeba wgrać na Raspberry drugich agentów (sekcje wyżej):

```
TASK_CMD="..." bash bench/run_b4.sh        # agenci centralni i dispatcher
# wgranie distributed_agent
set -a; . deploy/generated/bench.env; set +a
TASK_CMD="..." bash bench/run_b4.sh        # agenci rozproszeni
```

W każdym z `REPEAT` (5) przebiegów loadgen wysyła `TASKS` (20) zadań jedno po drugim i `BURST_TASKS` (10) naraz, a przed pierwszym przebiegiem przez `IDLE` (60 s) liczy wiadomości bez żadnych zadań. Linie podsumowania są też w pliku `b4_*.log`:
- `mqtt_msgs_per_min` – ruch bez zadań,
- `mqtt_msgs_per_task` – wiadomości wysłane do brokera na jedno zadanie,
- `mqtt_delivered_per_task` – wiadomości dostarczone przez broker na jedno zadanie. Ogłoszenia i zdarzenia DRAB dostaje każdy klaster, pozostałe wiadomości jeden odbiorca. Liczone z liczby wysłanych wiadomości i liczby klastrów (z `WORKERS`),
- `ack_ms_median` – czas przydziału.

Dispatcher jest sprawdzany z oknem ofert 1 s (domyślne) i 250 ms (takie jak w DRAB). Przy różnych oknach czas przydziału pokazywałby głównie różnicę ustawień, a nie wersji systemu.

Etykieta zawiera liczbę klastrów (`b4-n2-...`), więc test można powtórzyć dla 2, 3, 4... klastrów i porównać, jak rośnie liczba dostarczonych wiadomości: w wersji centralnej mniej więcej liniowo, w DRAB z kwadratem liczby klastrów.

## B5 – warunki sieci między klastrami

Działa w obu trybach, ale jest pomyślany dla agentów rozproszonych:

```
set -a; . deploy/generated/bench.env; set +a
SSH_PASS=<hasło pi> TASK_CMD="..." bash bench/run_b5.sh
```

Scenariusze od `lcl` do `edg20` pochodzą z pracy Michalke i in. (2025), *Evaluating the Impact of Inter-Cluster Communications in Edge Computing*, tabela III. Liczba w nazwie to dodatkowy czas RTT między dwoma klastrami. Na każdym Raspberry `netem` dodaje opóźnienie RTT/2, jitter RTT/10 i utratę 0,008% na każdą ms RTT:

| Scenariusz | Opóźnienie | Jitter | Utrata |
| --- | --- | --- | --- |
| `lcl` | +0 ms | +0 ms | 0% |
| `edg2.5` | +1,25 ms | +0,25 ms | 0,02% |
| `edg5` | +2,5 ms | +0,5 ms | 0,04% |
| `edg10` | +5 ms | +1 ms | 0,08% |
| `edg15` | +7,5 ms | +1,5 ms | 0,12% |
| `edg20` | +10 ms | +2 ms | 0,16% |
| `edg50` | +25 ms | +5 ms | 0,4% |
| `edg100` | +50 ms | +10 ms | 0,8% |
| `edg200` | +100 ms | +20 ms | 1,6% |

`edg50`, `edg100` i `edg200` nie ma w pracy, są policzone tą samą regułą. W nich opóźnienie zbliża się do czasów ustawionych w DRAB, więc widać granicę działania przy domyślnych ustawieniach. Skrypt przyjmuje dowolną liczbę, np. `SCENARIOS="edg150 edg300"`.

W każdym scenariuszu skrypt robi `REPEAT` (10) razy:
- serię `SEQ_TASKS` (10) zadań wysyłanych jedno po drugim, która mierzy czas przydziału (`ack_ms`),
- serię `BURST_TASKS` (10) zadań naraz po `BURST_CPU` (1000m), w której klastry konkurują o zadania.

W serii naraz sprawdzane są dwie rzeczy:
- podwójne wykonania (kolumna `executions` większa niż 1),
- zadania bez wykonawcy. Jeśli zgłoszenie przejęcia wraca do klastra później niż po 2 × `CLAIM_TIMEOUT` (domyślnie 700 ms), klaster uznaje je za utracone, a pozostałe klastry uważają zadanie za zajęte. Zadanie rusza dopiero po wygaśnięciu dzierżawy, więc jego `total_ms` przekracza 125 s.

W trybie rozproszonym scenariusze z `TUNED_SCENARIOS` (`edg50 edg100 edg200`) są powtarzane z `CLAIM_TIMEOUT` = 1 s (`TUNED_CLAIM_TIMEOUT`, etykiety `b5-tuned-...`), co pokazuje, czy dłuższy czas usuwa ten problem.

`netem` działa na interfejsie, przez który Raspberry łączy się z brokerem (inny: `NETEM_IFACE`), a po zakończeniu skryptu, także po błędzie albo Ctrl+C, jest usuwany. Wynik każdej serii jest w `b5.csv`, a jednolinijkowe podsumowanie (mediana i p95 czasu, liczba podwójnych wykonań) wypisuje się na końcu.

## B6 – awarie

Działa w obu trybach, więc tak jak B4 trzeba go uruchomić w obu etapach:

```
set -a; . deploy/generated/bench.env; set +a
SSH_PASS=<hasło pi> TASK_CMD="..." bash bench/run_b6.sh
```

W każdej fazie loadgen wysyła `TASKS` (20) zadań, średnio co 2,5 s (`RATE`), po `CPU` (750m). Jeden klaster jest w stanie obsłużyć je sam, więc nieudane zadania wynikają z awarii, a nie z braku miejsca. 5 s po starcie fazy:

| Faza | Co się dzieje |
| --- | --- |
| `none` | nic, punkt odniesienia |
| `cut` | ostatni Raspberry z `WORKERS` (inny: `FAULT_WORKER`) traci sieć na `CUT_TIME` (20 s) |
| `restart` | jego agent jest restartowany |
| `stop` | jego agent jest wyłączony na `STOP_TIME` (150 s), dłużej niż dzierżawa zadania (2 min + 5 s) |
| `dispatcher` | dispatcher jest wyłączony na `CUT_TIME` (20 s), tylko w trybie centralnym |

Fazy są powtarzane `REPEAT` (3) razy, można je wybrać, np. `PHASES="none dispatcher"`. Gdy agent nie przyjmuje połączenia, loadgen wysyła zadanie do następnego, tak jak klient, który zna adresy wszystkich klastrów. W trybie centralnym jest tylko jeden adres.

Klient, który czekał na odpowiedź w chwili awarii, dostaje błąd, ale zadanie może się i tak wykonać na drugim klastrze. Widać to w `b6.csv`: wiersz z błędem i `completed` = 1. Wiersz z `completed` = 0 to zadanie, które przepadło. Dlatego po każdej fazie loadgen jeszcze przez `LINGER` (150 s) słucha MQTT. Pierwszego, przerwanego wykonania loadgen nie liczy, bo wyłączony agent nie wysyła wyniku.

Po skrypcie, także po błędzie, `netem` jest usuwany, a agent uruchomiony. Jeden tryb trwa ok. godziny.

## B7 – funkcja celu przy słabym łączu

```
set -a; . deploy/generated/bench.env; set +a
SSH_PASS=<hasło pi> TASK_CMD="..." bash bench/run_b7.sh
```

Ostatni Raspberry z `WORKERS` ma ustawione `LINK_QUALITY=unstable` i co `PERIOD` (30 s) traci sieć na `DOWN_TIME` (10 s). Te same zadania (`TASKS` = 30, średnio co 2,5 s) są wysyłane z funkcją celu `legacy` i `reliability`, po `REPEAT` (5) razy. W trybie rozproszonym zadania są zlecane tylko pozostałym klastrom, więc słabe łącze wpływa na zadanie dopiero wtedy, gdy trafi ono na ten klaster. Przy jednakowych łączach obie funkcje wybierają ten sam klaster, dlatego porównanie ma sens tylko wtedy, gdy klastry się różnią.

## Wyniki

Skopiuj wyniki z VM na swój komputer:
```
scp -r main-kubernetes@192.168.1.120:~/bench-results .
```

W B3 na jednym klastrze nie może działać naraz więcej zadań, niż mieści (3 przy domyślnych ustawieniach, kolumny `cluster`, `ack_at`, `done_at`).

## Kolumny CSV

| Kolumna | Znaczenie |
| --- | --- |
| `label` | etykieta serii (`cold`/`warm`, `b2-w<waga>`, nazwa strategii albo `drab`, `b4-n<klastry>-...`, `b5-...`, `b6-...`, `b7-...`) |
| `total_ms` | czas od wysłania zlecenia do odpowiedzi dispatchera (w trybie rozproszonym: agenta) |
| `ack_ms` | czas od wysłania zlecenia do ACK klastra, który wykonał zadanie (w DRAB: do zgłoszenia `TASK_TAKEN`) |
| `pod_ms` | czas działania poda według agenta, razem z pobraniem obrazu |
| `status` | `Succeeded`, `Failed`, `Timeout`, `FailedToCreate`; puste, gdy dispatcher odrzucił zadanie |
| `cluster` | klaster, który wykonał zadanie |
| `image_cached` | czy ten klaster miał obraz w chwili składania oferty |
| `bids` | liczba ofert (przy `reauction` ze wszystkich licytacji tego zadania; w DRAB liczba klastrów, które złożyły ofertę) |
| `dispatches` | ile razy zadanie zostało wysłane do klastra (w DRAB: liczba zgłoszeń `TASK_TAKEN`) |
| `resignations` | ile razy klaster odpowiedział RES (w DRAB: zgłoszenia `TASK_TAKEN`, po których zadanie nie zostało wykonane, np. przegrana kolizja) |
| `error` | treść błędu, gdy zadanie zostało odrzucone |
| `executions` | na ilu klastrach zadanie zostało wykonane (ACK w trybie centralnym, `TASK_COMPLETED` w DRAB); więcej niż 1 oznacza podwójne wykonanie |
| `completed` | ile razy zadanie zakończyło się wynikiem `Succeeded`, liczone tak samo w obu trybach; 0 oznacza, że zadanie przepadło |
