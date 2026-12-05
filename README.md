# System Obsługi Przesyłek Kurierskich (Event-Driven Architecture)

Rozproszony system obsługi przesyłek kurierskich zbudowany w architekturze sterowanej zdarzeniami (**Event-Driven Architecture**) z wykorzystaniem **Apache Kafka**, **ASP.NET Core Web API** oraz **PostgreSQL**.

System realizuje pełny cykl życia przesyłki (od rejestracji u nadawcy, przez odbiór i próby doręczenia przez kuriera, aż po doręczenie lub automatyczny zwrot do nadawcy po 3 nieudanych próbach) przy pomocy trzech niezależnych mikroserwisów komunikujących się wyłącznie asynchronicznie.

---

## Wymagania środowiskowe

Do uruchomienia projektu na dowolnym komputerze wymagane są:
* **.NET SDK** w wersji **8.0 lub nowszej** (projekt przetestowany na .NET 11)
* **Docker** oraz **Docker Compose** (np. Docker Desktop)
* **Git**
* **Visual Studio Code** z rozszerzeniami *REST Client* oraz *Markdown Preview Mermaid Support*

---

## Architektura i porty usług

| Usługa / Kontener | Port lokalny | Opis |
| :--- | :--- | :--- |
| **SenderService** | `http://localhost:5001` | Moduł Nadawcy (rejestracja przesyłek, seeder danych startowych) |
| **CourierService** | `http://localhost:5002` | Moduł Kuriera (odbiór, doręczenia, obsługa 3 nieudanych prób) |
| **RecipientService** | `http://localhost:5003` | Moduł Odbiorcy (śledzenie statusu i historii przesyłki) |
| **PostgreSQL** | `localhost:5432` | Baza danych (osobne bazy: `sender_db`, `courier_db`, `recipient_db`) |
| **Apache Kafka** | `localhost:9092` | Broker wiadomości (tryb KRaft, temat `shipment-events`) |
| **Kafka UI** | `http://localhost:8080` | Panel webowy do podglądu tematów i zdarzeń w Kafce |

---

## Instrukcja uruchomienia aplikacji

1. **Sklonuj repozytorium:**
   ```bash
   git clone https://github.com/Bartolomeo223/Courier-System
   ```

2. **Uruchom infrastrukturę (PostgreSQL, Apache Kafka, Kafka UI):**
   ```bash
   docker compose up -d
   ```
   Odczekaj ok. 10–15 sekund, aż broker Kafka w pełni się uruchomi (status kontenerów można sprawdzić poleceniem `docker compose ps`).

3. **Zbuduj solucję:**
   ```bash
   dotnet build
   ```

4. **Uruchom trzy mikroserwisy (w osobnych oknach/kartach terminala):**
   * Terminal 1 (Moduł Nadawcy):
```bash
dotnet run --project src/SenderService
```
   * Terminal 2 (Moduł Kuriera):
```bash
dotnet run --project src/CourierService
```
   * Terminal 3 (Moduł Odbiorcy):
```bash
dotnet run --project src/RecipientService
```
   *Uwaga: Bazy danych oraz tabele są tworzone automatycznie przy starcie każdego z serwisów (`Database.EnsureCreated()`).*

---

## Dane startowe (Demonstracyjne)

Dane demonstracyjne są ładowane **automatycznie przy pierwszym uruchomieniu `SenderService`**. Jeśli tabela `Shipments` w bazie `sender_db` jest pusta, aplikacja automatycznie tworzy dwie przykładowe przesyłki i publikuje dla nich zdarzenia `ShipmentCreated` w Kafce:
* `PL-DEMO-000001` (Nadawca: *Księgarnia Alfa*, Odbiorca: *Anna Nowak*)
* `PL-DEMO-000002` (Nadawca: *Sklep Sportowy Beta*, Odbiorca: *Piotr Wiśniewski*)

---

## Prezentacja działania i dokumentacja API

* **Swagger UI** dostępny jest dla każdego mikroserwisu pod adresami:
  * Nadawca: `http://localhost:5001/swagger`
  * Kurier: `http://localhost:5002/swagger`
  * Odbiorca: `http://localhost:5003/swagger`
* **Kolekcja zapytań HTTP:** W katalogu głównym znajduje się plik `demo.http`, pozwalający przejść cały scenariusz biznesowy (nadanie -> odbiór -> 3 nieudane próby doręczenia -> zwrot -> podgląd historii) bezpośrednio z poziomu VS Code (wymaga rozszerzenia *REST Client*).
* **Dokumentacja projektowa:** Szczegółowy opis systemu, diagramy C4 oraz analiza architektury znajdują się w pliku [`docs/dokumentacja.md`](docs/dokumentacja.md).
