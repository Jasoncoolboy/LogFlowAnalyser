# 🪵 LogFlow Analyzer

LogFlow Analyzer is a high-performance log processing tool designed to handle massive log directories (20GB+) on a standard workstation. It transforms flat log files into a **reconstructed linear flow** of events, allowing developers to track a request as it hops across different threads, services, and identifiers.

## 🌟 Core Features

- **Causal Trace Discovery:** If you search for a Case ID, the tool doesn't just find that ID—it looks for other IDs (UUIDs, Transaction IDs) mentioned in those logs and recursively fetches their logs too.
- **Hybrid Search Engine:** 
    - **Instant Lookup:** Uses **RocksDB** for $\text{O}(1)$ point-lookups of IDs.
    - **Deep Scan:** Falls back to a high-speed linear scan if you search for a raw string/text.
- **Memory-Efficient:** Uses **JDK 21 Virtual Threads** and streaming I/O to ensure the application doesn't crash even when processing 20GB+ of data.
- **Linear Timeline:** Automatically sorts events from multiple files and different threads into a single chronological sequence.

---

## 🚀 Quick Start (Docker)

You do **not** need to install Java or Maven on your computer. Only **Docker Desktop** is required.

### 1. Configure your Log Path
Open `docker-compose.yml` and edit the `volumes` section to point to your local log folder:

```yaml
volumes:
  # Change the left side to your actual local path
  - /path/to/your/logs:/logs 
  - ./log_index_data:/db
```

### 2. Launch the Application
Run the following command in your terminal:

```bash
docker-compose up --build
```

### 3. Using the Tool
Once the application finishes the initial indexing (it will say `Indexing complete`), you can interact with it via the terminal:

- Enter a **Case ID** (e.g., `2000049`)
- Enter a **UUID** (e.g., `0f5b6986-83b8-44e4-ba92-0e2869a6dcd2`)
- Enter a **Keyword** (e.g., `NullPointerException` or `Payment Failed`)
- Type `exit` to quit.

---

## 📖 Usage Examples

### Example 1: Searching by Case ID (The Root)
**Input:** `2000049`

**What happens:**
1. The app finds all lines containing `2000049`.
2. It notices a line says: `Request to get LoanApplication : 0f5b6986-...`.
3. It automatically adds `0f5b6986-...` to its search list.
4. It jumps to all logs for that UUID.
5. It presents a sorted timeline showing the Request $\rightarrow$ Loan App $\rightarrow$ Database $\rightarrow$ Response.

### Example 2: Searching by a UUID (The Specifics)
**Input:** `960e9a0a-92c3-4106-bbe1-008b95b015a2`

**What happens:**
The app instantly jumps to the exact byte offsets in the files where this UUID appears, ignoring the rest of the 20GB of data.

### Example 3: Searching by Log Text (The "Vague" Search)
**Input:** `Payment Gateway Timeout`

**What happens:**
The app performs a fast linear scan of all files. Once it finds the line with "Payment Gateway Timeout," it looks for any IDs on that line and then uses the RocksDB index to find everything else related to that specific failed transaction.

---

## ⚙️ Technical Architecture

| Component | Technology | Purpose |
| :--- | :--- | :--- |
| **Index Store** | RocksDB | Stores `ID $\rightarrow$ FileOffset` mapping for instant retrieval. |
| **Concurrency** | Virtual Threads | Allows thousands of concurrent file reads without OS overhead. |
| **Sorting** | PriorityQueue | Ensures events from different files are merged chronologically. |
| **Data Model** | Java Records | Minimizes heap memory usage per log event. |

## 🛠️ Troubleshooting & Tuning

- **Memory:** If you encounter `OutOfMemory` errors on extremely large indices, increase the memory limit in the `Dockerfile`:
  `ENTRYPOINT ["java", "-Xms8g", "-Xmx16g", "-jar", "app.jar"]`
- **Re-indexing:** To force a fresh index, simply delete the `log_index_data` folder on your local machine and restart the container.
