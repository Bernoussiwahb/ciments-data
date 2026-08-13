# Règles de qualité

Les règles évaluent les données elles-mêmes, jamais `data_quality_flag`, afin d’éviter de “valider par l’étiquette” injectée par le générateur. Toutes les erreurs ci-dessous ont la sévérité `ERROR` et conduisent la ligne en quarantaine. Un signal métier inhabituel, par exemple une alarme sur une mesure physiquement valide, n’est pas une erreur de donnée.

| rule_id | field | description | severity | condition de validité | action | quarantine_reason |
|---|---|---|---|---|---|---|
| DQ-001 | identifiants requis / timestamp | Valeur obligatoire | ERROR | Non NULL et non vide | QUARANTINE | MISSING_REQUIRED_FIELD |
| DQ-002 | timestamp | Temps événement ISO 8601 lisible | ERROR | Cast timestamp réussi | QUARANTINE | INVALID_TIMESTAMP |
| DQ-003 | site/workshop/equipment ID | Format sûr | ERROR | `^[A-Z0-9]+(?:[_-][A-Z0-9]+)*$` | QUARANTINE | INVALID_IDENTIFIER |
| DQ-004 | equipment_type | Type configuré | ERROR | Présent dans `equipment_ranges.yml` | QUARANTINE | UNKNOWN_EQUIPMENT_TYPE |
| DQ-005 | operating_state | État autorisé | ERROR | RUNNING/STOPPED/IDLE/MAINTENANCE | QUARANTINE | UNKNOWN_OPERATING_STATE |
| DQ-006 | champs numériques | Nombre fini et castable | ERROR | Cast double réussi | QUARANTINE | INVALID_NUMERIC_VALUE |
| DQ-007 | champs physiques | Pas de valeur négative interdite | ERROR | Valeur >= 0 | QUARANTINE | NEGATIVE_FORBIDDEN |
| DQ-008 | capteurs | Plage physique par type quand RUNNING | ERROR | min <= valeur <= max | QUARANTINE | PHYSICAL_RANGE_VIOLATION |
| DQ-009 | production / état | Production nulle hors RUNNING | ERROR | débit et tonnes = 0 | QUARANTINE | PRODUCTION_STATE_INCONSISTENCY |
| DQ-010 | maintenance_flag | Cohérence exacte avec MAINTENANCE | ERROR | flag = (state = MAINTENANCE) | QUARANTINE | MAINTENANCE_FLAG_INCONSISTENCY |
| DQ-011 | énergie | Énergie = puissance × intervalle | ERROR | écart relatif <= 2 % | QUARANTINE | ENERGY_FORMULA_INCONSISTENCY |
| DQ-012 | énergie spécifique | Ratio cohérent et absent sans production | ERROR | énergie/production à ±2 % | QUARANTINE | SPECIFIC_ENERGY_INCONSISTENCY |
| DQ-013 | measurement_id | Identifiant non dupliqué dans le lot | ERROR | rang de fenêtre = 1 | QUARANTINE | DUPLICATE_MEASUREMENT_ID |

## Structure de quarantaine

Chaque rejet conserve `original_data` au format JSON, `quality_rule_id`, `error_code`, `error_message`, `severity`, `rejection_timestamp`, `rejection_date`, `batch_id` et `pipeline_name`. Une ligne peut violer plusieurs règles ; le pipeline conserve un tableau des problèmes puis une représentation déterministe de la cause prioritaire pour éviter de multiplier artificiellement les lignes rejetées.

## Tolérances et contrôles croisés

Les tolérances de 2 % sont centralisées dans `config/project.yml`. Elles absorbent l’arrondi numérique, pas une incohérence métier importante. Les validateurs contrôlent le schéma, les comptes, les doublons résiduels, les nulls obligatoires, les valeurs interdites, les partitions et les manifestes. Le validateur Gold recalcule production, énergie et lignes depuis Silver/Quarantaine, indépendamment des tables agrégées.

