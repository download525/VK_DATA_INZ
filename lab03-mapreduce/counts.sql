WITH vacancies AS (
    SELECT id, name, key_skills
    FROM jobs
    QUALIFY row_number() OVER (PARTITION BY id ORDER BY rowid) = 1
), skills AS (
    SELECT DISTINCT id, lower(trim(skill)) AS skill_name
    FROM vacancies, unnest(string_split(key_skills, ',')) AS t(skill)
    WHERE lower(name) LIKE '%php%'
      AND regexp_matches(lower(name), 'разработчик|программист|developer')
      AND trim(skill) <> ''
), pairs AS (
    SELECT a.id, a.skill_name AS x, b.skill_name AS y
    FROM skills a JOIN skills b ON a.id = b.id AND a.skill_name < b.skill_name
), stacks AS (
    SELECT [skill_name] AS stack FROM skills
    UNION ALL
    SELECT [x, y] FROM pairs
    UNION ALL
    SELECT [x, y, s.skill_name] FROM pairs p
    JOIN skills s ON p.id = s.id AND p.y < s.skill_name
)
SELECT stack, count(*) AS frequency
FROM stacks GROUP BY stack
