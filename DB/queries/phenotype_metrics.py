from typing import List, Dict

from DB.queries.intrahost_helpers import get_alt_freq_where
from DB.textutils import text

from DB.engine import get_async_session
from DB.queries.date_count_helpers import get_extract_clause, get_group_by_clause, get_order_by_clause, \
    MID_COLLECTION_DATE_CALCULATION, YEAR, CHUNK, BIN_START, BIN_END, get_date_column_names
from DB.queries.helpers import get_appropriate_translations_table_and_id
from api.models import PhenotypeMetricInfo
from parser.parser import parser
from utils.constants import DateBinOpt, COLLECTION_DATE, ColumnNames, TableNames


async def get_all_pheno_metrics() -> List[PhenotypeMetricInfo]:
    query = f'''
        select
            id,
            {ColumnNames.phenotype_metric_name} as name,
            {ColumnNames.phenotype_metric_assay_type} as assay_type
        from {TableNames.phenotype_metrics}
    '''
    async with get_async_session() as session:
        res = await session.execute(text(query))
        out_data = [PhenotypeMetricInfo(**row) for row in res.mappings().all()]
    return out_data


async def get_min_max_pheno_metric_value(phenotype_metric_name: str) -> List:
    query = f"""
        select min(pmv.value) as min_value, max(pmv.value) as max_value
        from {TableNames.phenotype_metric_values} pmv
        inner join {TableNames.phenotype_metrics} pm on pm.id = pmv.{ColumnNames.phenotype_metric_id}
        where pm.{ColumnNames.phenotype_metric_name} = :pm_name
    """
    async with get_async_session() as session:
        res = await session.execute(text(query), {'pm_name': phenotype_metric_name})
        row = res.one_or_none()
    if row is None:
        return [None, None]
    min_val, max_val = row
    return [min_val, max_val]


async def get_gff_features_for_pheno_metric(phenotype_metric_name: str) -> List[str]:
    query = f"""
        select distinct aa.{ColumnNames.gff_feature}
        from {TableNames.phenotype_metric_values} pmv
        inner join {TableNames.phenotype_metrics} pm on pm.id = pmv.{ColumnNames.phenotype_metric_id}
        inner join {TableNames.amino_acids} aa on aa.id = pmv.{ColumnNames.amino_acid_id}
        where pm.{ColumnNames.phenotype_metric_name} = :pm_name
        order by aa.{ColumnNames.gff_feature}
    """
    async with get_async_session() as session:
        res = await session.execute(text(query), {'pm_name': phenotype_metric_name})
    return [row[0] for row in res.all()]


async def count_variants_or_mutations_gte_pheno_value_by_collection_date(
    date_bin: DateBinOpt,
    phenotype_metric_name: str,
    phenotype_metric_value_threshold: float,
    days: int,
    max_span_days: int,
    where: str,
    table  # Type[IntraHostVariant] | Type[Mutation]
):
    # todo: needs to be updated or removed
    user_where_clause = ''
    if where is not None:
        user_where_clause = f'and ({parser.parse(where)})'

    extract_clause = get_extract_clause(COLLECTION_DATE, date_bin, days)
    group_by_clause = get_group_by_clause(date_bin)
    order_by_clause = get_order_by_clause(date_bin)

    translations_table, translations_join_id_col = get_appropriate_translations_table_and_id(table)

    async with get_async_session() as session:
        res = await session.execute(
            text(
                f'''
                select
                {extract_clause},
                count(distinct aa_id) filter (where value >= {phenotype_metric_value_threshold}) as n_gte,
                count(distinct aa_id) as n
                from(
                    select
                    value,
                    aa_id,
                    {MID_COLLECTION_DATE_CALCULATION}
                    from (
                        select
                        pmv.value as value,
                        aa.id as aa_id,
                        collection_start_date, collection_end_date,
                        collection_end_date - collection_start_date as collection_span
                        from samples s
                        left join geo_locations gl on gl.id = s.geo_location_id
                        inner join {table.__tablename__} VM on VM.sample_id = s.id
                        inner join samples_lineages sl on sl.sample_id = s.id
                        inner join lineages l ON l.id = sl.lineage_id
                        inner join lineage_systems ls on ls.id = l.lineage_system_id
                        left join {translations_table} t on t.{translations_join_id_col} = VM.id
                        left join amino_acids aa on aa.id = t.amino_acid_id
                        inner join phenotype_metric_values pmv ON pmv.amino_acid_id = aa.id
                        inner join phenotype_metrics pm on pm.id = pmv.phenotype_metric_id
                        where num_nulls(collection_end_date, collection_start_date) = 0
                        and pm.{ColumnNames.phenotype_metric_name} = :pm_name
                        {user_where_clause}
                    )
                    where collection_span <= {max_span_days}
                )
                {group_by_clause}
                {order_by_clause}
                '''
            ),
            {
                'pm_name': phenotype_metric_name
            }
        )
    out_data = []
    for r in res:
        date = date_bin.format_iso_chunk(r[0], r[1])
        out_data.append(
            {
                "date": date,
                "n_gte": r[2],
                "n": r[3]
            }
        )
    return out_data


async def count_mutations_gte_pheno_value_by_collection_date(
    date_bin: DateBinOpt,
    phenotype_metric_name: str,
    phenotype_metric_value_threshold: float,
    days: int,
    max_span_days: int,
    where: str | None,
) -> List[Dict]:
    user_where_clause = ''
    if where is not None:
        user_where_clause = f'and ({parser.parse(where)})'

    extract_clause = get_extract_clause(COLLECTION_DATE, date_bin, days)
    group_by_clause = get_group_by_clause(date_bin)
    order_by_clause = get_order_by_clause(date_bin)

    match date_bin:
        case DateBinOpt.week | DateBinOpt.month:
            bin_select_cols = f'{YEAR}, {CHUNK}'
        case DateBinOpt.day:
            bin_select_cols = f'{BIN_END}, {BIN_START}'
        case _:
            raise NotImplementedError

    query = f'''
        with binned_samples as (
            select s.id as sample_id,
                {MID_COLLECTION_DATE_CALCULATION}
            from {TableNames.samples} s
            left join {TableNames.geo_locations} gl on gl.id = s.{ColumnNames.geo_location_id}
            left join {TableNames.samples_lineages} sl on sl.{ColumnNames.sample_id} = s.id
            left join {TableNames.lineages} l on l.id = sl.{ColumnNames.lineage_id}
            left join {TableNames.lineage_systems} ls on ls.id = l.{ColumnNames.lineage_system_id}
            where num_nulls({ColumnNames.collection_end_date}, {ColumnNames.collection_start_date}) = 0
              and ({ColumnNames.collection_end_date} - {ColumnNames.collection_start_date}) <= :max_span_days
              {user_where_clause}
        ),
        bins as (
            select {extract_clause},
                   rb_build_agg(sample_id) as bm
            from binned_samples
            {group_by_clause}
        ),
        scored as (
            select pmv.{ColumnNames.amino_acid_id} as aa_id, pmv.value as value
            from {TableNames.phenotype_metric_values} pmv
            inner join {TableNames.phenotype_metrics} pm on pm.id = pmv.{ColumnNames.phenotype_metric_id}
            where pm.{ColumnNames.phenotype_metric_name} = :pm_name
        ),
        per as (
            select {bin_select_cols},
                   sc.value as value,
                   rb_and_cardinality(m.{ColumnNames.samples_present}, b.bm) as card
            from bins b
            cross join scored sc
            inner join {TableNames.cns_samples_by_amino_acid} m on m.{ColumnNames.amino_acid_id} = sc.aa_id
        )
        select {bin_select_cols},
               count(*) filter (where card > 0 and value >= :threshold) as n_gte,
               count(*) filter (where card > 0) as n
        from per
        {group_by_clause}
        having count(*) filter (where card > 0) > 0
        {order_by_clause}
    '''
    async with get_async_session() as session:
        res = await session.execute(
            text(query),
            {
                'pm_name': phenotype_metric_name,
                'threshold': phenotype_metric_value_threshold,
                'max_span_days': max_span_days,
            }
        )
        rows = res.all()
    out_data = []
    for r in rows:
        date = date_bin.format_iso_chunk(r[0], r[1])
        out_data.append(
            {
                "date": date,
                "n_gte": r[2],
                "n": r[3]
            }
        )
    return out_data


async def count_variants_gte_pheno_value_by_collection_date(
    date_bin: DateBinOpt,
    phenotype_metric_name: str,
    phenotype_metric_value_threshold: float,
    days: int,
    max_span_days: int,
    where: str | None,
    min_alt_freq: float,
    max_alt_freq: float,
) -> List[Dict]:
    user_where_clause = ''
    if where is not None:
        user_where_clause = f'and ({parser.parse(where)})'

    extract_clause = get_extract_clause(COLLECTION_DATE, date_bin, days)
    group_by_clause = get_group_by_clause(date_bin)
    order_by_clause = get_order_by_clause(date_bin)
    alt_freq_where, alt_freq_params = get_alt_freq_where(min_alt_freq, max_alt_freq)

    match date_bin:
        case DateBinOpt.week | DateBinOpt.month:
            bin_select_cols = f'{YEAR}, {CHUNK}'
        case DateBinOpt.day:
            bin_select_cols = f'{BIN_END}, {BIN_START}'
        case _:
            raise NotImplementedError

    query = f'''
        with binned_samples as (
            select s.id as sample_id,
                {MID_COLLECTION_DATE_CALCULATION}
            from {TableNames.samples} s
            left join {TableNames.geo_locations} gl on gl.id = s.{ColumnNames.geo_location_id}
            left join {TableNames.samples_lineages} sl on sl.{ColumnNames.sample_id} = s.id
            left join {TableNames.lineages} l on l.id = sl.{ColumnNames.lineage_id}
            left join {TableNames.lineage_systems} ls on ls.id = l.{ColumnNames.lineage_system_id}
            where num_nulls({ColumnNames.collection_end_date}, {ColumnNames.collection_start_date}) = 0
              and ({ColumnNames.collection_end_date} - {ColumnNames.collection_start_date}) <= :max_span_days
              {user_where_clause}
        ),
        bins as (
            select {extract_clause},
                   rb_build_agg(sample_id) as bm
            from binned_samples
            {group_by_clause}
        ),
        scored as (
            select pmv.{ColumnNames.amino_acid_id} as aa_id, pmv.value as value
            from {TableNames.phenotype_metric_values} pmv
            inner join {TableNames.phenotype_metrics} pm on pm.id = pmv.{ColumnNames.phenotype_metric_id}
            where pm.{ColumnNames.phenotype_metric_name} = :pm_name
        ),
        carriers as (
            select v.{ColumnNames.amino_acid_id} as aa_id,
                   rb_or_agg(v.{ColumnNames.samples_present}) as bm
            from {TableNames.ih_samples_by_amino_acid} v
            inner join scored sc on sc.aa_id = v.{ColumnNames.amino_acid_id}
            where {alt_freq_where}
            group by v.{ColumnNames.amino_acid_id}
        ),
        per as (
            select {bin_select_cols},
                   sc.value as value,
                   rb_and_cardinality(ca.bm, b.bm) as card
            from bins b
            cross join scored sc
            inner join carriers ca on ca.aa_id = sc.aa_id
        )
        select {bin_select_cols},
               count(*) filter (where card > 0 and value >= :threshold) as n_gte,
               count(*) filter (where card > 0) as n
        from per
        {group_by_clause}
        having count(*) filter (where card > 0) > 0
        {order_by_clause}
    '''
    async with get_async_session() as session:
        res = await session.execute(
            text(query),
            {
                'pm_name': phenotype_metric_name,
                'threshold': phenotype_metric_value_threshold,
                'max_span_days': max_span_days,
            } | alt_freq_params
        )
        rows = res.all()
    out_data = []
    for r in rows:
        date = date_bin.format_iso_chunk(r[0], r[1])
        out_data.append(
            {
                "date": date,
                "n_gte": r[2],
                "n": r[3]
            }
        )
    return out_data


async def _phenotype_metric_value_quantile(
    phenotype_metric_name: str,
    quantile: float,
    intra_host: bool,
    min_alt_freq: float = 0,
    max_alt_freq: float = 1
) -> Dict[str, float | None]:
    if intra_host:
        carrier_table = TableNames.ih_samples_by_amino_acid
        alt_freq_where, alt_freq_params = get_alt_freq_where(min_alt_freq, max_alt_freq)
        alt_freq_where = f'and {alt_freq_where}'
    else:
        carrier_table = TableNames.cns_samples_by_amino_acid
        alt_freq_where = ''
        alt_freq_params = dict()

    query = f"""
        select percentile_disc(:quantile) within group (order by pmv.value)
        from {TableNames.phenotype_metric_values} pmv
        inner join {TableNames.phenotype_metrics} pm on pm.id = pmv.{ColumnNames.phenotype_metric_id}
        where pm.{ColumnNames.phenotype_metric_name} = :pm_name
          and pmv.value != 0
          and exists (
              select 1
              from {carrier_table} c
              where c.{ColumnNames.amino_acid_id} = pmv.{ColumnNames.amino_acid_id}
              {alt_freq_where}
          )
    """
    async with get_async_session() as session:
        res = await session.scalars(
            text(query),
            {'pm_name': phenotype_metric_name, 'quantile': quantile} | alt_freq_params
        )
        value = res.first()
    return {
        "quantile": quantile,
        "phenotype_metric_value": value
    }


async def get_phenotype_metric_value_by_variant_quantile(
    phenotype_metric_name: str,
    quantile: float,
    min_alt_freq: float,
    max_alt_freq: float
) -> Dict[str, float | None]:
    return await _phenotype_metric_value_quantile(
        phenotype_metric_name,
        quantile,
        intra_host=True,
        min_alt_freq=min_alt_freq,
        max_alt_freq=max_alt_freq
    )


async def get_phenotype_metric_value_by_mutation_quantile(
    phenotype_metric_name: str,
    quantile: float
) -> Dict[str, float | None]:
    return await _phenotype_metric_value_quantile(phenotype_metric_name, quantile, intra_host=False)


async def get_pheno_value_for_mutations_by_sample_and_collection_date(
    date_bin: DateBinOpt,
    phenotype_metric_name: str,
    days: int,
    max_span_days: int,
    samples_where: str | None,
    lineages_where: str | None,
    gff_feature: str | None
) -> List[Dict]:
    user_where_clause = ''
    if samples_where is not None:
        user_where_clause = f'and ({parser.parse(samples_where)})'

    params = {
        'pm_name': phenotype_metric_name,
        'max_span_days': max_span_days,
    }
    if gff_feature is not None:
        params['gff_feature'] = gff_feature

    lineages_join_and_where = ''
    if lineages_where is not None:
        lineages_join_and_where = \
            f'''
            inner join samples_lineages sl using (sample_id)
            inner join lineages l on l.id = sl.lineage_id
            inner join lineage_systems ls on ls.id = l.lineage_system_id
            where {parser.parse(lineages_where)}
            group by sample_id, mid_collection_date
            '''

    extract_clause = get_extract_clause(COLLECTION_DATE, date_bin, days)
    group_by_clause = get_group_by_clause(date_bin, extra_cols=[ColumnNames.gff_feature])
    order_by_clause = get_order_by_clause(date_bin)

    gff_where_clause = ''
    gff_param = dict()
    if gff_feature is not None:
        gff_where_clause = f'and {ColumnNames.gff_feature} = :{ColumnNames.gff_feature}'
        gff_param = {ColumnNames.gff_feature: gff_feature}

    query = (
        f'''
        with matching_samples as (
            select distinct s.id as sample_id,
                   {MID_COLLECTION_DATE_CALCULATION}
            from samples s
            left join geo_locations gl on gl.id = s.geo_location_id
            where (s.collection_end_date - s.collection_start_date) <= :max_span_days 
            {user_where_clause}
        ),
        match_lineages as (
            select sample_id,
                   mid_collection_date
            from matching_samples ms
            {lineages_join_and_where} 
        )
        select {extract_clause},
               {ColumnNames.gff_feature},
               percentile_cont(0.25) within group (order by pmv_value_sum) as pmv_sum_q1,
               percentile_cont(0.5) within group (order by pmv_value_sum) as pmv_sum_median,
               percentile_cont(0.75) within group (order by pmv_value_sum) as pmv_sum_q3,
               percentile_cont(0.25) within group (order by n_scored_mutations) as n_scores_q1,
               percentile_cont(0.5) within group (order by n_scored_mutations) as n_scores_median,
               percentile_cont(0.75) within group (order by n_scored_mutations) as n_scores_q3
        from match_lineages
        inner join {TableNames.cache_cns_pmv_sums} cache using (sample_id)
        inner join phenotype_metrics pm on pm.id = cache.phenotype_metric_id
        where pm.phenotype_metric_name = :pm_name
        {gff_where_clause}
        {group_by_clause}
        {order_by_clause};
        '''
    )
    async with get_async_session() as session:
        res = await session.execute(
            text(query),
            {
                'pm_name': phenotype_metric_name,
                'max_span_days': max_span_days,
            } | gff_param
        )
        rows = res.mappings().all()
    out_data = []
    for r in rows:
        datecol1, datecol2 = get_date_column_names(date_bin, joined=False)
        date = date_bin.format_iso_chunk(r[datecol1], r[datecol2])
        out_data.append(
            {
                "date": date,
                ColumnNames.gff_feature: r[ColumnNames.gff_feature],
                "aggregate_value_q1": r['pmv_sum_q1'],
                "aggregate_value_median": r['pmv_sum_median'],
                "aggregate_value_q3": r['pmv_sum_q3'],
                "n_aa_q1": r['n_scores_q1'],
                "n_aa_median": r['n_scores_median'],
                "n_aa_q3": r['n_scores_q3'],
            }
        )
    return out_data


async def get_pheno_value_for_variants_by_sample_and_collection_date(
    date_bin: DateBinOpt,
    phenotype_metric_name: str,
    days: int,
    max_span_days: int,
    where: str | None,
    min_alt_freq: float,
    max_alt_freq: float,
    gff_feature: str | None = None
) -> List[Dict]:
    user_where_clause = ''
    if where is not None:
        user_where_clause = f'and ({parser.parse(where)})'

    # Restrict to one feature as early as possible: everything downstream (bitmap union and
    # intersection per change, per-sample sums) starts from `scored`.
    gff_feature_join = ''
    gff_feature_params = {}
    if gff_feature is not None:
        gff_feature_join = (
            f'inner join {TableNames.amino_acids} aa_f on aa_f.id = pmv.{ColumnNames.amino_acid_id} '
            f'and aa_f.{ColumnNames.gff_feature} = :gff_feature'
        )
        gff_feature_params['gff_feature'] = gff_feature

    extract_clause = get_extract_clause(COLLECTION_DATE, date_bin, days)
    group_by_clause = get_group_by_clause(date_bin, extra_cols=[ColumnNames.gff_feature])
    order_by_clause = get_order_by_clause(date_bin)
    alt_freq_where, alt_freq_params = get_alt_freq_where(min_alt_freq, max_alt_freq)

    # There is no by-sample transposition of the intra-host data, so the per-sample view has to be
    # rebuilt: collapse each scored change's frequency bins into one bitmap, intersect that with
    # the sample subset, then unnest back to sample ids.
    per_sample_cte = f'''
          matching_bm as (
              select coalesce(rb_build_agg(sample_id), rb_build('{{}}')) as bm
              from matching_samples
          ),
          carriers as (
              select v.{ColumnNames.amino_acid_id} as aa_id,
                     rb_or_agg(v.{ColumnNames.samples_present}) as bm
              from {TableNames.ih_samples_by_amino_acid} v
              inner join scored sc on sc.aa_id = v.{ColumnNames.amino_acid_id}
              where {alt_freq_where}
              group by v.{ColumnNames.amino_acid_id}
          ),
          per_sample as (
              select s2.id as sample_id,
                     {ColumnNames.gff_feature},
                     s2.{ColumnNames.collection_start_date} as collection_start_date,
                     s2.{ColumnNames.collection_end_date} as collection_end_date,
                     sum(sc.value) as aggregate_value,
                     count(*) as n_amino_acid_mutations
              from carriers c
              inner join scored sc using (aa_id)
              cross join lateral unnest(
                  rb_to_array(c.bm & (select bm from matching_bm))
              ) as u({ColumnNames.sample_id})
              inner join {TableNames.samples} s2 on s2.id = u.{ColumnNames.sample_id}
              inner join {TableNames.amino_acids} aa on aa.id = aa_id
              group by s2.id, s2.{ColumnNames.collection_start_date}, s2.{ColumnNames.collection_end_date}, {ColumnNames.gff_feature}
          )'''

    query = f'''
              with matching_samples as (
                  select s.id as sample_id,
                         s.{ColumnNames.collection_start_date} as collection_start_date,
                         s.{ColumnNames.collection_end_date} as collection_end_date
                  from {TableNames.samples} s
                  left join {TableNames.geo_locations} gl on gl.id = s.{ColumnNames.geo_location_id}
                  left join {TableNames.samples_lineages} sl on sl.{ColumnNames.sample_id} = s.id
                  left join {TableNames.lineages} l on l.id = sl.{ColumnNames.lineage_id}
                  left join {TableNames.lineage_systems} ls on ls.id = l.{ColumnNames.lineage_system_id}
                  where num_nulls(s.{ColumnNames.collection_end_date}, s.{ColumnNames.collection_start_date}) = 0
                    and (s.{ColumnNames.collection_end_date} - s.{ColumnNames.collection_start_date}) <= :max_span_days
                    {user_where_clause}
                  group by s.id, s.{ColumnNames.collection_start_date}, s.{ColumnNames.collection_end_date}
              ),
              scored as (
                  select pmv.{ColumnNames.amino_acid_id} as aa_id, pmv.value as value
                  from {TableNames.phenotype_metric_values} pmv
                  inner join {TableNames.phenotype_metrics} pm on pm.id = pmv.{ColumnNames.phenotype_metric_id}
                  {gff_feature_join}
                  where pm.{ColumnNames.phenotype_metric_name} = :pm_name
              ),
              {per_sample_cte}
              select
              {extract_clause},
              {ColumnNames.gff_feature},
              percentile_cont(0.25) within group (order by aggregate_value) as q1,
              percentile_cont(0.5) within group (order by aggregate_value) as median,
              percentile_cont(0.75) within group (order by aggregate_value) as q3,
              percentile_cont(0.25) within group (order by n_amino_acid_mutations) as q1_aa,
              percentile_cont(0.5) within group (order by n_amino_acid_mutations) as median_aa,
              percentile_cont(0.75) within group (order by n_amino_acid_mutations) as q3_aa
              from (
                  select
                  aggregate_value,
                  n_amino_acid_mutations,
                  {ColumnNames.gff_feature},
                  {MID_COLLECTION_DATE_CALCULATION}
                  from per_sample
              ) binned
              {group_by_clause}
              {order_by_clause}
          '''
    async with get_async_session() as session:
        res = await session.execute(
            text(query),
            {
                'pm_name': phenotype_metric_name,
                'max_span_days': max_span_days
            } | alt_freq_params | gff_feature_params
        )
        rows = res.mappings().all()
    out_data = []
    for r in rows:
        datecol1, datecol2 = get_date_column_names(date_bin, joined=False)
        date = date_bin.format_iso_chunk(r[datecol1], r[datecol2])
        out_data.append(
            {
                "date": date,
                "aggregate_value_q1": r['q1'],
                "aggregate_value_median": r['median'],
                "aggregate_value_q3": r['q3'],
                "n_aa_q1": r['q1_aa'],
                "n_aa_median": r['median_aa'],
                "n_aa_q3": r['q3_aa'],
                ColumnNames.gff_feature: r[ColumnNames.gff_feature]
            }
        )
    return out_data
