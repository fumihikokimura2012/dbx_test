def run():
    query = """
    CREATE OR REPLACE VIEW `se-sandbox`.`sedemo`.`node_46452901_salesprediction_customer_prepared` AS 
    SELECT 
        `顧客ID`,
        `誕生日`,
        `初回購入金額`,
        `性別`,
        `IP`,
        `ページ閲覧数`,
        `キャンペーン`,
        `売上`,
        `誕生日_parsed`,
        CAST( (IF((((YEAR(TO_TIMESTAMP(TO_TIMESTAMP_NTZ('2025-08-13 01:24:01'))) - YEAR(`誕生日_parsed`)) * 12 + (MONTH(TO_TIMESTAMP(TO_TIMESTAMP_NTZ('2025-08-13 01:24:01'))) - MONTH(`誕生日_parsed`))) + (CASE WHEN TO_TIMESTAMP(TO_TIMESTAMP_NTZ('2025-08-13 01:24:01')) > `誕生日_parsed` THEN CASE WHEN from_unixtime(UNIX_TIMESTAMP(TO_TIMESTAMP(TO_TIMESTAMP_NTZ('2025-08-13 01:24:01'))), '2000-01-dd HH:mm:ss') < from_unixtime(UNIX_TIMESTAMP(`誕生日_parsed`), '2000-01-dd HH:mm:ss') THEN -1 ELSE 0 END ELSE CASE WHEN from_unixtime(UNIX_TIMESTAMP(TO_TIMESTAMP(TO_TIMESTAMP_NTZ('2025-08-13 01:24:01'))), '2000-01-dd HH:mm:ss') > from_unixtime(UNIX_TIMESTAMP(`誕生日_parsed`), '2000-01-dd HH:mm:ss') THEN 1 ELSE 0 END END)) / 12 < 0, CEIL((((YEAR(TO_TIMESTAMP(TO_TIMESTAMP_NTZ('2025-08-13 01:24:01'))) - YEAR(`誕生日_parsed`)) * 12 + (MONTH(TO_TIMESTAMP(TO_TIMESTAMP_NTZ('2025-08-13 01:24:01'))) - MONTH(`誕生日_parsed`))) + (CASE WHEN TO_TIMESTAMP(TO_TIMESTAMP_NTZ('2025-08-13 01:24:01')) > `誕生日_parsed` THEN CASE WHEN from_unixtime(UNIX_TIMESTAMP(TO_TIMESTAMP(TO_TIMESTAMP_NTZ('2025-08-13 01:24:01'))), '2000-01-dd HH:mm:ss') < from_unixtime(UNIX_TIMESTAMP(`誕生日_parsed`), '2000-01-dd HH:mm:ss') THEN -1 ELSE 0 END ELSE CASE WHEN from_unixtime(UNIX_TIMESTAMP(TO_TIMESTAMP(TO_TIMESTAMP_NTZ('2025-08-13 01:24:01'))), '2000-01-dd HH:mm:ss') > from_unixtime(UNIX_TIMESTAMP(`誕生日_parsed`), '2000-01-dd HH:mm:ss') THEN 1 ELSE 0 END END)) / 12), FLOOR((((YEAR(TO_TIMESTAMP(TO_TIMESTAMP_NTZ('2025-08-13 01:24:01'))) - YEAR(`誕生日_parsed`)) * 12 + (MONTH(TO_TIMESTAMP(TO_TIMESTAMP_NTZ('2025-08-13 01:24:01'))) - MONTH(`誕生日_parsed`))) + (CASE WHEN TO_TIMESTAMP(TO_TIMESTAMP_NTZ('2025-08-13 01:24:01')) > `誕生日_parsed` THEN CASE WHEN from_unixtime(UNIX_TIMESTAMP(TO_TIMESTAMP(TO_TIMESTAMP_NTZ('2025-08-13 01:24:01'))), '2000-01-dd HH:mm:ss') < from_unixtime(UNIX_TIMESTAMP(`誕生日_parsed`), '2000-01-dd HH:mm:ss') THEN -1 ELSE 0 END ELSE CASE WHEN from_unixtime(UNIX_TIMESTAMP(TO_TIMESTAMP(TO_TIMESTAMP_NTZ('2025-08-13 01:24:01'))), '2000-01-dd HH:mm:ss') > from_unixtime(UNIX_TIMESTAMP(`誕生日_parsed`), '2000-01-dd HH:mm:ss') THEN 1 ELSE 0 END END)) / 12))) AS BIGINT) AS `年齢`
      FROM (
        SELECT 
            `顧客ID`,
            `誕生日`,
            `初回購入金額`,
            `性別`,
            `IP`,
            `ページ閲覧数`,
            `キャンペーン`,
            `売上`,
            CASE 
      WHEN REGEXP_LIKE(LOWER(CAST( (`誕生日`) AS STRING)), '^((0?[1-9])|(1[012]))/((0?[1-9])|([12][0-9])|(3[01]))/[0-9]{4}$') THEN TO_UTC_TIMESTAMP(TO_TIMESTAMP(CAST(`誕生日` AS STRING),'MM/dd/yyyy'), 'UTC')
      ELSE NULL
    END AS `誕生日_parsed`
          FROM `se-sandbox`.`sedemo`.`node_46452901_salesprediction_customer_copy` `__input_table`
        ) `__dku_before_xxx`;
    """
    spark.sql(query)

    query = """
    CREATE OR REPLACE TABLE `se-sandbox`.`sedemo`.`node_46452901_salesprediction_customer_prepared_by_` AS 
    SELECT 
        `性別` AS `性別`,
        SUM(`ページ閲覧数`) AS `ページ閲覧数_sum`,
        SUM(`売上`) AS `売上_sum`,
        COUNT(*) AS `count`
      FROM (
        SELECT 
            `顧客ID` AS `顧客ID`,
            `誕生日` AS `誕生日`,
            `誕生日_parsed` AS `誕生日_parsed`,
            `年齢` AS `年齢`,
            `初回購入金額` AS `初回購入金額`,
            `性別` AS `性別`,
            `IP` AS `IP`,
            `ページ閲覧数` AS `ページ閲覧数`,
            `キャンペーン` AS `キャンペーン`,
            `売上` AS `売上`
          FROM `se-sandbox`.`sedemo`.`node_46452901_salesprediction_customer_prepared`
        ) `dku__beforegrouping`
      GROUP BY `性別`;
    """
    spark.sql(query)

    query = """
    DROP VIEW IF EXISTS `se-sandbox`.`sedemo`.`node_46452901_salesprediction_customer_prepared`;
    """
    spark.sql(query)

if __name__=='__main__':
    run()