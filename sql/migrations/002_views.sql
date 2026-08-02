BEGIN;

CREATE OR REPLACE VIEW presentation.v_avg_similarity_per_source AS
SELECT
    source.chembl_id AS source_chembl_id,
    AVG(fact.similarity_score) AS average_similarity_score
FROM gold.fact_molecule_similarity AS fact
JOIN gold.dim_molecule AS source
  ON source.molecule_key = fact.source_molecule_key
GROUP BY source.chembl_id;

CREATE OR REPLACE VIEW presentation.v_avg_alogp_deviation AS
SELECT
    source.chembl_id AS source_chembl_id,
    AVG(ABS(target.alogp - source.alogp)) AS average_alogp_deviation
FROM gold.fact_molecule_similarity AS fact
JOIN gold.dim_molecule AS source
  ON source.molecule_key = fact.source_molecule_key
JOIN gold.dim_molecule AS target
  ON target.molecule_key = fact.target_molecule_key
GROUP BY source.chembl_id;

CREATE OR REPLACE VIEW presentation.v_similarity_navigation AS
SELECT
    source_chembl_id,
    target_chembl_id,
    similarity_score,
    LEAD(target_chembl_id, 1) OVER (
        PARTITION BY source_chembl_id
        ORDER BY similarity_score DESC, target_chembl_id
    ) AS next_most_similar_target_chembl_id,
    NTH_VALUE(target_chembl_id, 2) OVER (
        PARTITION BY source_chembl_id
        ORDER BY similarity_score DESC, target_chembl_id
        ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
    ) AS second_most_similar_target_chembl_id
FROM (
    SELECT
        source.chembl_id AS source_chembl_id,
        target.chembl_id AS target_chembl_id,
        fact.similarity_score
    FROM gold.fact_molecule_similarity AS fact
    JOIN gold.dim_molecule AS source
      ON source.molecule_key = fact.source_molecule_key
    JOIN gold.dim_molecule AS target
      ON target.molecule_key = fact.target_molecule_key
) AS similarities;

CREATE OR REPLACE VIEW presentation.v_similarity_rollup AS
SELECT
    CASE
        WHEN GROUPING(source.chembl_id) = 1 THEN 'TOTAL'
        ELSE source.chembl_id
    END AS source_chembl_id,
    CASE
        WHEN GROUPING(source.aromatic_rings) = 1 THEN 'TOTAL'
        ELSE COALESCE(source.aromatic_rings::TEXT, 'UNKNOWN')
    END AS aromatic_rings,
    CASE
        WHEN GROUPING(source.heavy_atoms) = 1 THEN 'TOTAL'
        ELSE COALESCE(source.heavy_atoms::TEXT, 'UNKNOWN')
    END AS heavy_atoms,
    AVG(fact.similarity_score) AS average_similarity_score
FROM gold.fact_molecule_similarity AS fact
JOIN gold.dim_molecule AS source
  ON source.molecule_key = fact.source_molecule_key
GROUP BY GROUPING SETS (
    (source.chembl_id),
    (source.aromatic_rings, source.heavy_atoms),
    (source.heavy_atoms),
    ()
);

-- PostgreSQL views have fixed columns, while source chembl_ids are data-driven.
-- This function creates the required 10-source pivot view after the mart loads.
CREATE OR REPLACE FUNCTION presentation.refresh_similarity_pivot()
RETURNS VOID
LANGUAGE plpgsql
AS $$
DECLARE
    source_columns TEXT;
BEGIN
    SELECT STRING_AGG(
        FORMAT(
            'MAX(similarity_score) FILTER (WHERE source_chembl_id = %L) AS %I',
            source_chembl_id,
            source_chembl_id
        ),
        ', ' ORDER BY source_chembl_id
    )
    INTO source_columns
    FROM (
        SELECT candidate.source_chembl_id
        FROM (
            SELECT DISTINCT source.chembl_id AS source_chembl_id
            FROM gold.fact_molecule_similarity AS fact
            JOIN gold.dim_molecule AS source
              ON source.molecule_key = fact.source_molecule_key
        ) AS candidate
        ORDER BY MD5(candidate.source_chembl_id)
        LIMIT 10
    ) AS selected_sources;

    IF source_columns IS NULL THEN
        EXECUTE 'CREATE OR REPLACE VIEW presentation.v_similarity_pivot '
             || 'AS SELECT NULL::TEXT AS target_chembl_id WHERE FALSE';
        RETURN;
    END IF;

    EXECUTE FORMAT(
        'CREATE OR REPLACE VIEW presentation.v_similarity_pivot AS
         SELECT target_chembl_id, %s
         FROM (
             SELECT source.chembl_id AS source_chembl_id,
                    target.chembl_id AS target_chembl_id,
                    fact.similarity_score
             FROM gold.fact_molecule_similarity fact
             JOIN gold.dim_molecule source
               ON source.molecule_key = fact.source_molecule_key
             JOIN gold.dim_molecule target
               ON target.molecule_key = fact.target_molecule_key
             WHERE source.chembl_id IN (
                 SELECT selected.chembl_id
                 FROM (
                     SELECT candidate2.chembl_id
                     FROM (
                         SELECT DISTINCT source2.chembl_id
                         FROM gold.fact_molecule_similarity fact2
                         JOIN gold.dim_molecule source2
                           ON source2.molecule_key = fact2.source_molecule_key
                     ) AS candidate2
                     ORDER BY MD5(candidate2.chembl_id)
                     LIMIT 10
                 ) selected
             )
         ) values_to_pivot
         GROUP BY target_chembl_id
         ORDER BY target_chembl_id',
        source_columns
    );
END;
$$;

COMMIT;
