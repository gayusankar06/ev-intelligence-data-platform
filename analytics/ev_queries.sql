-- Use the Intelligence Database
USE ev_intelligence;

-- 1. EV Adoption by State (Demonstrating Partition Pruning)
-- Since the fact table is partitioned by registration_state and registration_year,
-- filtering on registration_state="WA" uses partition pruning.
SELECT 
    registration_state,
    registration_year,
    SUM(1) as total_evs
FROM fact_ev_adoption
WHERE registration_state = 'WA'
GROUP BY registration_state, registration_year
ORDER BY registration_year DESC;

-- 2. Most Popular EV Models
SELECT 
    m.make, 
    m.model, 
    COUNT(f.fact_id) as total_adopted
FROM fact_ev_adoption f
JOIN dim_ev_model m ON f.model_id = m.model_id
GROUP BY m.make, m.model
ORDER BY total_adopted DESC
LIMIT 10;

-- 3. Top 5 Counties by EV Adoption
SELECT 
    l.county,
    COUNT(f.fact_id) as total_evs
FROM fact_ev_adoption f
JOIN dim_location l ON f.location_id = l.location_id
GROUP BY l.county
ORDER BY total_evs DESC
LIMIT 5;

-- 4. Correlation of Average Range and Average Sentiment
SELECT 
    m.make,
    AVG(f.electric_range) as avg_range,
    AVG(f.sentiment_score) as avg_sentiment
FROM fact_ev_adoption f
JOIN dim_ev_model m ON f.model_id = m.model_id
GROUP BY m.make
ORDER BY avg_sentiment DESC;
