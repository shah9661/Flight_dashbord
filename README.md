# ✈️ Flights Analytics Dashboard

A Streamlit app that analyzes flight booking data (IndiGo dataset) stored in a PostgreSQL database — search flights between cities, and explore trends like airline distribution, busiest airports, and daily flight volume.

**Live demo:** [flightdashbord-mrqznjkgxauhssjwwkdz7h.streamlit.app](https://flightdashbord-mrqznjkgxauhssjwwkdz7h.streamlit.app)

---
## Screenshots

### Home
![Home]<img width="1205" height="633" alt="image" src="https://github.com/user-attachments/assets/3e81299f-16fd-40bd-acbd-ce142f6b48c7" />



### Check Flights
![Check Flights]<img width="767" height="481" alt="image" src="https://github.com/user-attachments/assets/ae10e3a2-b814-41f3-aaac-6a83dd49b28d" />



### Flights by Airline
![Analytics Pie](screenshots/analytics-pie.png)

### Busiest Airports
![Busiest Airports]<img width="915" height="496" alt="image" src="https://github.com/user-attachments/assets/9bab19ac-da80-47e2-a2e9-52678b52bb33" />


### Flights per Day
![Flights per Day]<img width="763" height="442" alt="image" src="https://github.com/user-attachments/assets/117d7e52-2e42-4d43-8336-7fb413083910" />



## What it does

- **Check Flights** — pick a source and destination city, get a table of all matching flights (airline, route, departure time, duration, price)
- **Analytics** — three visualizations built from the same dataset:
  - Pie chart of flights by airline
  - Bar chart of the busiest airports (by total departures + arrivals)
  - Line chart of daily flight frequency over time

Screenshots below show all three in action.

## Tech Stack

- **Python**
- **Streamlit** — UI
- **PostgreSQL** — data storage
- **psycopg2** — DB driver, with connection pooling (`SimpleConnectionPool`)
- **Pandas** — tabular data for the flight search table
- **Plotly** (`graph_objects` + `express`) — all charts

## Project Structure

```
.
├── app.py              # Streamlit UI (Check Flights + Analytics pages)
├── database.py         # DB class — connection pool + all queries
├── createdb.py      # one-time script to create the `indigo` table
├── load_csv_fast.py         # one-time script to bulk-load indigo.csv into Postgres
└── requirements.txt             # requirements file
```

## Database

Single table, `public.indigo`:

```sql
CREATE TABLE IF NOT EXISTS public.indigo (
    airline TEXT,
    date_of_journey DATE,
    source TEXT,
    destination TEXT,
    route TEXT,
    dep_time TIME,
    duration INTEGER,
    total_stops TEXT,
    price INTEGER
);
```

`database.py` wraps everything through a `SimpleConnectionPool` (1–5 connections) so the app isn't opening a fresh connection per query. Each method (`fetch_city_name`, `fetch_all_flight`, `fetch_airline_frequency`, `fetch_busy_airport`, `daily_frequency`) grabs a connection, runs its query, and returns it to the pool in a `finally` block — fails safe by returning empty lists/data on any DB error instead of crashing the UI.

## Setup

1. Clone the repo and install dependencies:
   ```bash
   pip install streamlit psycopg2-binary pandas plotly python-dotenv
   ```

2. Create a `.env` file:
   ```
   DB_HOST=your_host
   DB_NAME=your_db
   DB_USER=your_user
   DB_PASSWORD=your_password
   ```

3. Create the table and load the data:
   ```bash
   python create_table.py
   python load_csv.py
   ```

4. Run the app:
   ```bash
   streamlit run app.py
   ```

## Possible Improvements

- Add price-range and airline filters on the Check Flights page
- Cache query results (`@st.cache_data`) so Analytics doesn't hit the DB on every rerun
- Add a "cheapest flight" highlight for a searched route
- Deploy the Postgres instance with proper indexing on `source`/`destination` for faster lookups at scale

---

Built as part of a series of data/full-stack mini-projects — feedback welcome!
