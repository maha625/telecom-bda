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

-- ---------------------------------------------------------------------------
-- Sprint 3 - Machine Learning : analyses du churn
-- ---------------------------------------------------------------------------

-- Comparaison des modèles du dernier entraînement
SELECT m.model_name,
       m.is_best,
       ROUND(m.cv_auc_roc, 4) AS cv_auc_roc,
       ROUND(m.test_auc_roc, 4) AS test_auc_roc,
       ROUND(m.test_precision, 4) AS test_precision,
       ROUND(m.test_recall, 4) AS test_recall,
       ROUND(m.test_f1, 4) AS test_f1,
       m.meets_criteria
FROM churn_model_metrics m
JOIN (SELECT MAX(trained_at) AS last_run FROM churn_model_metrics) l
  ON m.trained_at = l.last_run
ORDER BY m.cv_auc_roc DESC;

-- Evolution des performances du meilleur modèle d'un entraînement à l'autre
SELECT trained_at,
       model_name,
       ROUND(test_auc_roc, 4) AS test_auc_roc,
       ROUND(test_precision, 4) AS test_precision,
       ROUND(test_recall, 4) AS test_recall
FROM churn_model_metrics
WHERE is_best = true
ORDER BY trained_at;

-- Distribution des niveaux de risque par date de scoring
SELECT scored_date,
       risk_level,
       COUNT(*) AS nb_clients,
       ROUND(AVG(churn_score), 4) AS avg_score
FROM churn_ml_predictions
GROUP BY scored_date, risk_level
ORDER BY scored_date DESC, risk_level;

-- Les 20 clients les plus a risque avec leur profil
SELECT p.msisdn,
       p.churn_score,
       p.model_version,
       d.contract_type,
       d.tenure_months,
       d.monthly_calls,
       d.monthly_data_mb,
       d.nb_complaints
FROM churn_ml_predictions p
JOIN churn_dataset d ON p.msisdn = d.msisdn
WHERE p.risk_level = 'HIGH'
ORDER BY p.churn_score DESC
LIMIT 20;

-- Taux de churn observe par type de contrat
SELECT COALESCE(contract_type, 'UNKNOWN') AS contract_type,
       COUNT(*) AS nb_clients,
       ROUND(AVG(churn), 4) AS churn_rate,
       ROUND(AVG(nb_complaints), 2) AS avg_complaints
FROM churn_dataset
GROUP BY COALESCE(contract_type, 'UNKNOWN')
ORDER BY churn_rate DESC;
