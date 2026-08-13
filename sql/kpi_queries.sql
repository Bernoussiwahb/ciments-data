USE ciments_big_data;

-- 1. Équipement produisant le plus.
SELECT equipment_id, SUM(total_production_tonnes) AS production_tonnes
FROM gold_equipment_daily_kpi GROUP BY equipment_id
ORDER BY production_tonnes DESC LIMIT 10;

-- 2. Équipement consommant le plus.
SELECT equipment_id, SUM(total_electrical_energy_kwh) AS energy_kwh
FROM gold_equipment_daily_kpi GROUP BY equipment_id
ORDER BY energy_kwh DESC LIMIT 10;

-- 3. Consommation spécifique quotidienne pondérée.
SELECT event_date,
       SUM(total_electrical_energy_kwh) / NULLIF(SUM(total_production_tonnes), 0)
         AS weighted_specific_energy_kwh_t
FROM gold_equipment_daily_kpi GROUP BY event_date ORDER BY event_date;

-- 4. Site avec le plus d'arrêts.
SELECT site_id, SUM(stopped_hours) AS stopped_hours
FROM gold_site_daily_kpi GROUP BY site_id ORDER BY stopped_hours DESC;

-- 5. Nombre de lignes rejetées.
SELECT SUM(rejected_rows) AS rejected_rows FROM gold_data_quality_daily;

-- 6. Disponibilité par équipement recalculée sur les durées agrégées.
SELECT equipment_id,
       SUM(running_hours) / NULLIF(SUM(running_hours + stopped_hours + idle_hours), 0)
         AS availability_rate
FROM gold_equipment_daily_kpi GROUP BY equipment_id ORDER BY equipment_id;

-- 7. Journée la plus énergivore.
SELECT event_date, SUM(total_electrical_energy_kwh) AS energy_kwh
FROM gold_site_daily_kpi GROUP BY event_date ORDER BY energy_kwh DESC LIMIT 1;

-- 8. Alarmes par atelier.
SELECT workshop_id, SUM(alarm_count) AS alarm_count
FROM gold_alarms_daily GROUP BY workshop_id ORDER BY alarm_count DESC;

-- 9. Évolution quotidienne de la production.
SELECT event_date, SUM(total_production_tonnes) AS production_tonnes
FROM gold_site_daily_kpi GROUP BY event_date ORDER BY event_date;

-- 10. Maintenance par équipement.
SELECT equipment_id, SUM(maintenance_hours) AS maintenance_hours
FROM gold_equipment_daily_kpi GROUP BY equipment_id ORDER BY maintenance_hours DESC;
