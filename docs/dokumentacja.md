# Dokumentacja Techniczna — System Obsługi Przesyłek Kurierskich

## 1. Opis systemu

### 1.1. Użytkownicy systemu
System obsługuje trzy role użytkowników, z których każda korzysta z dedykowanego mikroserwisu:
1. **Nadawca (Sender)** – rejestruje nową przesyłkę w systemie podając swoje dane oraz dane i adres odbiorcy, uzyskując unikalny numer przesyłki (`TrackingNumber`).
2. **Kurier (Courier)** – przegląda listy przesyłek oczekujących na odbiór od nadawców oraz przesyłek gotowych do doręczenia; rejestruje odbiór paczki, jej doręczenie lub nieudaną próbę doręczenia.
3. **Odbiorca (Recipient)** – na podstawie numeru przesyłki sprawdza jej bieżący status, liczbę nieudanych prób doręczenia oraz pełną, chronologiczną historię zdarzeń.

### 1.2. Obsługiwany proces biznesowy
1. **Nadanie przesyłki:** Nadawca wysyła żądanie utworzenia przesyłki. System generuje numer w formacie `PL-RRRRMMDD-XXXXXX` i publikuje zdarzenie `ShipmentCreated`.
2. **Odbiór od nadawcy:** Przesyłka staje się widoczna na liście do odbioru w module kuriera. Kurier potwierdza odebranie paczki (`ShipmentPickedUp`).
3. **Doręczenie lub nieudana próba:**
   * W przypadku obecności odbiorcy kurier potwierdza doręczenie (`ShipmentDelivered`), co kończy proces.
   * W przypadku niepowodzenia kurier rejestruje nieudaną próbę (`DeliveryAttemptFailed`).
4. **Automatyczny zwrot po 3 nieudanych próbach:** Gdy licznik nieudanych prób osiągnie wartość `3`, moduł kuriera automatycznie zmienia status przesyłki na `ReturnedToSender` i publikuje dodatkowe zdarzenie `ShipmentReturnedToSender`.

### 1.3. Mechanizm komunikacji i spójności zdarzeń
Mikroserwisy nie wywołują się nawzajem przez HTTP — jedynym kanałem integracji jest broker **Apache Kafka** (temat `shipment-events`):
* **Kolejność zdarzeń:** Każda wiadomość publikowana jest z `TrackingNumber` jako kluczem partycjonowania (`Message.Key`). Dzięki temu wszystkie zdarzenia dotyczące jednej przesyłki trafiają na tę samą partycję Kafki i są odczytywane w ścisłej kolejności ich wystąpienia.
* **Idempotentność:** Każde zdarzenie posiada unikalny identyfikator `EventId` (`Guid`). Konsumenci zapisują przetworzone identyfikatory w bazie danych, dzięki czemu ponowne dostarczenie tego samego komunikatu (gwarancja *at-least-once* w Kafce) jest ignorowane i nie powoduje duplikacji wpisów w historii ani wielokrotnego zliczenia nieudanej próby doręczenia.

### 1.4. Wykaz modułów, przechowywanych danych i najważniejszych klas

#### A. `CourierSystem.Contracts` (Biblioteka współdzielona)
* **Zadania:** Definiuje wspólny kontrakt zdarzeń oraz typów wyliczeniowych używanych przez wszystkie mikroserwisy.
* **Najważniejsze klasy/typy:**
  * `ShipmentEvent` – rekord reprezentujący zdarzenie domenowe (`EventId`, `EventType`, `TrackingNumber`, `OccurredAt`, dane adresowe, `AttemptNumber`, `Details`).
  * `ShipmentStatus` – wyliczenie stanów (`Created`, `PickedUp`, `DeliveryFailed`, `Delivered`, `ReturnedToSender`).
  * `ShipmentEventTypes` oraz `KafkaTopics` – stałe definiujące nazwy zdarzeń i nazwę tematu `shipment-events`.

#### B. `SenderService` (Moduł Nadawcy)
* **Zadania:** Przyjmowanie zleceń nadania przesyłek przez REST API, generowanie numerów śledzenia, ładowanie danych demonstracyjnych przy starcie oraz publikacja zdarzeń `ShipmentCreated`.
* **Przechowywane dane (baza `sender_db`):** Tabela `Shipments` przechowująca zarejestrowane nadania (`Id`, `TrackingNumber`, `SenderName`, `RecipientName`, `RecipientAddress`, `CreatedAt`).
* **Najważniejsze klasy:**
  * `ShipmentsController` – udostępnia endpointy `POST /api/shipments` oraz `GET /api/shipments`.
  * `KafkaProducerService` – serializuje `ShipmentEvent` do JSON i wysyła do Kafki z kluczem `TrackingNumber`.
  * `SenderDbContext` & `Shipment` – mapowanie encji w Entity Framework Core.

#### C. `CourierService` (Moduł Kuriera)
* **Zadania:** Nasłuchiwanie nowych przesyłek z Kafki, udostępnianie list paczek do odbioru i doręczenia, egzekwowanie reguły 3 nieudanych prób oraz publikacja zdarzeń zmian statusu.
* **Przechowywane dane (baza `courier_db`):**
  * Tabela `Shipments` (`TrackingNumber`, dane adresowe, aktualny `Status`, licznik `FailedAttempts`).
  * Tabela `ProcessedEvents` (`EventId`, `ProcessedAt`) – rejestr przetworzonych zdarzeń zapewniający idempotentność.
* **Najważniejsze klasy:**
  * `CourierKafkaConsumerService` – usługa w tle (`BackgroundService`) subskrybująca temat `shipment-events` w grupie `courier-service-group`.
  * `CourierShipmentsController` – endpointy `GET /to-pickup`, `GET /to-deliver`, `POST /{trackingNumber}/pickup`, `POST /{trackingNumber}/deliver`, `POST /{trackingNumber}/fail-delivery`.
  * `CourierDbContext`, `CourierShipment`, `ProcessedEvent`.

#### D. `RecipientService` (Moduł Odbiorcy)
* **Zadania:** Budowanie projekcji do odczytu (CQRS Read Model) na podstawie wszystkich zdarzeń z Kafki oraz udostępnianie aktualnego stanu i historii przesyłki.
* **Przechowywane dane (baza `recipient_db`):**
  * Tabela `Shipments` (bieżący stan przesyłki indeksowany po `TrackingNumber`).
  * Tabela `HistoryEntries` (chronologiczny dziennik zdarzeń z kluczem głównym `EventId`, gwarantującym brak duplikatów).
* **Najważniejsze klasy:**
  * `RecipientKafkaConsumerService` – usługa w tle (`BackgroundService`) aktualizująca projekcję przesyłki i dopisująca wpisy do historii.
  * `TrackingController` – udostępnia endpoint `GET /api/tracking/{trackingNumber}`.
  * `RecipientDbContext`, `ShipmentTracking`, `ShipmentHistoryEntry`.

---

## 2. Diagramy w modelu C4

### 2.1. Poziom 1: Diagram Kontekstu Systemu (C4 Context)

```mermaid
C4Context
  title Diagram Kontekstu Systemu Kurierskiego (C4 - Level 1)

  Person(sender, "Nadawca", "Rejestruje nowe przesyłki w systemie")
  Person(courier, "Kurier", "Odbiera paczki od nadawców i realizuje doręczenia")
  Person(recipient, "Odbiorca", "Sprawdza status oraz historię swojej przesyłki")

  System(courierSystem, "System Obsługi Przesyłek Kurierskich", "Rozproszony system zdarzeniowy zarządzający cyklem życia przesyłki od nadania do doręczenia lub zwrotu")

  Rel(sender, courierSystem, "Rejestruje przesyłkę", "REST API / JSON")
  Rel(courier, courierSystem, "Aktualizuje status odbioru i doręczenia", "REST API / JSON")
  Rel(recipient, courierSystem, "Pobiera status i historię przesyłki", "REST API / JSON")
```

### 2.2. Poziom 2: Diagram Kontenerów (C4 Container)

```mermaid
C4Container
  title Diagram Kontenerów Systemu Kurierskiego (C4 - Level 2)

  Person(sender, "Nadawca", "Użytkownik nadający paczkę")
  Person(courier, "Kurier", "Pracownik obsługujący dostawy")
  Person(recipient, "Odbiorca", "Adresat przesyłki")

  System_Boundary(system, "System Kurierski") {
    Container(senderApi, "SenderService", "C# / ASP.NET Core (Port 5001)", "Rejestracja przesyłek, generowanie numerów, seeder danych")
    Container(courierApi, "CourierService", "C# / ASP.NET Core (Port 5002)", "Obsługa odbiorów, doręczeń i logiki 3 nieudanych prób")
    Container(recipientApi, "RecipientService", "C# / ASP.NET Core (Port 5003)", "Projekcja śledzenia i historii przesyłek")

    ContainerQueue(kafka, "Apache Kafka", "Kafka 3.8 KRaft (Port 9092)", "Broker zdarzeń; temat 'shipment-events' partycjonowany po TrackingNumber")

    ContainerDb(senderDb, "sender_db", "PostgreSQL 16", "Przechowuje zarejestrowane przesyłki nadawcy")
    ContainerDb(courierDb, "courier_db", "PostgreSQL 16", "Przechowuje stan przesyłek kuriera oraz tabelę ProcessedEvents")
    ContainerDb(recipientDb, "recipient_db", "PostgreSQL 16", "Przechowuje projekcję statusu i historię zdarzeń (HistoryEntries)")
  }

  Rel(sender, senderApi, "POST /api/shipments", "HTTP/JSON")
  Rel(courier, courierApi, "POST /pickup, /deliver, /fail-delivery", "HTTP/JSON")
  Rel(recipient, recipientApi, "GET /api/tracking/{id}", "HTTP/JSON")

  Rel(senderApi, senderDb, "Zapisuje nadania", "EF Core / Npgsql")
  Rel(courierApi, courierDb, "Zapisuje stan i EventId", "EF Core / Npgsql")
  Rel(recipientApi, recipientDb, "Zapisuje historię i status", "EF Core / Npgsql")

  Rel(senderApi, kafka, "Publikuje ShipmentCreated", "TCP / Kafka Protocol")
  Rel(courierApi, kafka, "Publikuje i konsumuje zdarzenia", "TCP / Kafka Protocol")
  Rel(kafka, recipientApi, "Dostarcza wszystkie zdarzenia przesyłek", "TCP / Kafka Protocol")
```

### 2.3. Poziom 3: Diagram Komponentów dla `CourierService` (C4 Component)

```mermaid
C4Component
  title Diagram Komponentów - CourierService (C4 - Level 3)

  ContainerQueue(kafka, "Apache Kafka", "Temat: shipment-events")
  ContainerDb(courierDb, "courier_db", "PostgreSQL 16")

  Container_Boundary(courierService, "CourierService") {
    Component(controller, "CourierShipmentsController", "ASP.NET Core Controller", "Udostępnia endpointy REST dla kuriera i pilnuje reguły 3 nieudanych prób")
    Component(consumer, "CourierKafkaConsumerService", "BackgroundService", "Subskrybuje zdarzenia z Kafki i weryfikuje unikalność EventId")
    Component(producer, "KafkaProducerService", "Singleton Service", "Wysyła zdarzenia PickedUp, Delivered, DeliveryAttemptFailed, ReturnedToSender")
    Component(dbContext, "CourierDbContext", "EF Core DbContext", "Zarządza transakcjami na tabelach Shipments oraz ProcessedEvents")
  }

  Rel(controller, dbContext, "Aktualizuje status i licznik prób")
  Rel(controller, producer, "Zleca publikację zdarzenia")
  Rel(producer, kafka, "ProduceAsync(Key = TrackingNumber)")
  Rel(kafka, consumer, "Consume()")
  Rel(consumer, dbContext, "Sprawdza ProcessedEvents i zapisuje nowe przesyłki")
  Rel(dbContext, courierDb, "SQL / Npgsql")
```

---

## 3. Zalety i wady zastosowanej architektury

### Zalety

1. **Odporność na czasową niedostępność innych modułów (Temporal Decoupling)**
   * *Przykład z projektu:* Gdy usługa `RecipientService` jest zatrzymana (np. na czas wdrożenia nowej wersji), `SenderService` nadal bez zakłóceń przyjmuje nowe przesyłki (`POST /api/shipments`), a `CourierService` rejestruje kolejne próby doręczenia. Zdarzenia są bezpiecznie buforowane w temacie `shipment-events` w Kafce. Po ponownym uruchomieniu `RecipientKafkaConsumerService` automatycznie odczytuje zaległe komunikaty od ostatniego zatwierdzonego offsetu i uzupełnia bazę `recipient_db`.

2. **Łatwa rozbudowa systemu o nowe funkcjonalności bez ingerencji w istniejące usługi**
   * *Przykład z projektu:* Jeśli w przyszłości zajdzie potrzeba dodania modułu powiadomień e-mail/SMS dla odbiorcy przy nieudanej próbie doręczenia, wystarczy utworzyć nowy mikroserwis nasłuchujący tematu `shipment-events` z własnym `GroupId` (np. `notification-service-group`). Nie wymaga to żadnych zmian w kodzie `CourierShipmentsController` ani `SenderService`.

3. **Gwarancja kolejności zdarzeń dla pojedynczej przesyłki przy zachowaniu skalowalności**
   * *Przykład z projektu:* W klasie `KafkaProducerService` jako klucz wiadomości ustawiono numer przesyłki (`Key = shipmentEvent.TrackingNumber`). Dzięki temu wszystkie zdarzenia dla danej paczki (np. `ShipmentPickedUp`, następnie `DeliveryAttemptFailed`, a na końcu `ShipmentDelivered`) trafiają na tę samą partycję Kafki, więc `RecipientKafkaConsumerService` nigdy nie przetworzy ich w odwrotnej kolejności.

### Wady

1. **Konieczność ręcznej implementacji idempotentności i dodatkowy narzut na bazę danych**
   * *Przykład z projektu:* Ponieważ Kafka zapewnia gwarancję dostarczenia *at-least-once*, ponowne dostarczenie tego samego zdarzenia mogłoby zdublować wpis w historii odbiorcy. Wymusiło to utworzenie osobnej tabeli `ProcessedEvents` w `CourierDbContext` oraz sprawdzanie obecności `EventId` w bazie przy każdym komunikacie w `CourierKafkaConsumerService` i `RecipientKafkaConsumerService`.

2. **Spójność ostateczna (Eventual Consistency) widoczna dla użytkownika**
   * *Przykład z projektu:* Bezpośrednio po zarejestrowaniu przesyłki w `SenderService` (`POST /api/shipments`) przesyłka nie jest w tej samej milisekundzie widoczna w `CourierService` (`GET /api/courier/shipments/to-pickup`) ani w `RecipientService` (`GET /api/tracking/{trackingNumber}`). Musi najpierw przejść przez broker Kafka i zostać przetworzona przez konsumentów w tle, co wprowadza krótkie opóźnienie w propagacji stanu.

3. **Złożoność utrzymania wspólnego kontraktu i debugowania przepływu**
   * *Przykład z projektu:* Model zdarzenia `ShipmentEvent` w bibliotece `CourierSystem.Contracts` jest współdzielony przez wszystkie trzy usługi — zmiana nazwy lub typu pola (np. `AttemptNumber`) wymaga jednoczesnej aktualizacji i wdrożenia wszystkich trzech mikroserwisów. Ponadto prześledzenie błędu wymaga korelacji logów z trzech osobnych aplikacji oraz inspekcji wiadomości w Kafka UI.