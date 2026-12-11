USE telecom;

-- Evolution quotidienne du trafic
SELECT kpi_date,
       total_calls,
       voice_calls,
       sms_count,
       data_sessions,
       failure_rate,
       revenue_mad
FROM cdr_daily_kpi
ORDER BY kpi_date;

-- Top 20 clients par revenu
SELECT `rank`,
       msisdn,
       nb_calls,
       revenue_mad,
       period_start,
       period_end
FROM top_clients
ORDER BY revenue_mad DESC
LIMIT 20;

-- Performances des cellules surchargees ou degradees
SELECT cell_id,
       zone_name,
       cell_date,
       total_calls,
       failure_rate,
       peak_calls_per_min,
       status
FROM cell_performance
WHERE status IN ('OVERLOADED', 'DEGRADED')
ORDER BY cell_date DESC, peak_calls_per_min DESC;

-- Clients a risque eleve de churn
SELECT msisdn,
       churn_score,
       risk_level,
       model_version,
       scored_date
FROM churn_predictions
WHERE risk_level = 'HIGH'
  AND churn_flag = 1
ORDER BY churn_score DESC;

-- Profil des clients ayant le meilleur revenu
SELECT msisdn,
       nb_calls,
       active_days,
       failure_rate,
       revenue_mad,
       days_since_last_activity
FROM client_profile
ORDER BY revenue_mad DESC
LIMIT 20;

-- Comparaison du volume journalier et du taux d'echec
SELECT kpi_date,
       total_calls,
       failed_calls,
       dropped_calls,
       ROUND(failure_rate * 100, 2) AS failure_rate_pct,
       ROUND(drop_rate * 100, 2) AS drop_rate_pct
FROM cdr_daily_kpi
ORDER BY kpi_date;
