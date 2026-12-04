from collections import defaultdict
from typing import List, Dict

from DB.textutils import text

from DB.engine import get_async_session
from DB.queries.date_count_helpers import get_extract_clause, get_group_by_clause, get_order_by_clause, \
    YEAR, CHUNK, BIN_START, BIN_END, MID_COLLECTION_DATE_CALCULATION
from api.models import LineageCountInfo, LineageAbundanceInfo, LineageInfo, LineageAbundanceSummaryInfo, \
    LineageCountWithPrevalenceInfo, MutationProfileWithPrevalenceInfo, LineageRelationshipsInfo
from DB.queries.lineage_helpers import get_lineage_ids_query, parse_lineage_name
from parser.parser import parser
from utils.constants import DateBinOpt, NtOrAa, NUCLEOTIDE_CHARACTERS, TableNames, ColumnNames, COLLECTION_DATE


async def get_all_lineages_by_lineage_system(lineage_system_name: str) -> List[LineageInfo]:
    query = f'''
        select
            l.id as lineage_id,
            l.{ColumnNames.lineage_name} as lineage_name,
            ls.id as lineage_system_id,
            ls.{ColumnNames.lineage_system_name} as lineage_system_name
        from {TableNames.lineages} l
        inner join {TableNames.lineage_systems} ls on l.{ColumnNames.lineage_system_id} = ls.id
        where ls.{ColumnNames.lineage_system_name} = :lineage_system_name
    '''
    async with get_async_session() as session:
        res = await session.execute(text(query), {'lineage_system_name': lineage_system_name})
        out_data = [LineageInfo(**row) for row in res.mappings().all()]
    return out_data


async def get_lineage_relationships(
    lineage: str,
    lineage_system_name: str
) -> LineageRelationshipsInfo | None:
    """
    Get a lineage's immediate parents and children. Returns None if no such lineage exists, so the
    caller can tell an unknown lineage from a known one with no relatives.
    """
    target_query = f'''
        select
            l.id as lineage_id,
            l.{ColumnNames.lineage_name} as lineage_name,
            ls.id as lineage_system_id,
            ls.{ColumnNames.lineage_system_name} as lineage_system_name
        from {TableNames.lineages} l
        inner join {TableNames.lineage_systems} ls on ls.id = l.{ColumnNames.lineage_system_id}
        where l.{ColumnNames.lineage_name} = :input_lineage
              and ls.{ColumnNames.lineage_system_name} = :input_lineage_system_name
    '''

    relationships_query = f'''
        select
            'parent' as relationship,
            l.id as lineage_id,
            l.{ColumnNames.lineage_name} as lineage_name,
            ls.id as lineage_system_id,
            ls.{ColumnNames.lineage_system_name} as lineage_system_name
        from {TableNames.lineages_immediate_children} lic
        inner join {TableNames.lineages} l on l.id = lic.{ColumnNames.parent_id}
        inner join {TableNames.lineage_systems} ls on ls.id = l.{ColumnNames.lineage_system_id}
        where lic.{ColumnNames.child_id} = :input_lineage_id
        union all
        select
            'child',
            l.id,
            l.{ColumnNames.lineage_name},
            ls.id,
            ls.{ColumnNames.lineage_system_name}
        from {TableNames.lineages_immediate_children} lic
        inner join {TableNames.lineages} l on l.id = lic.{ColumnNames.child_id}
        inner join {TableNames.lineage_systems} ls on ls.id = l.{ColumnNames.lineage_system_id}
        where lic.{ColumnNames.parent_id} = :input_lineage_id
        order by 1, 3
    '''

    async with get_async_session() as session:
        target = (
            await session.execute(
                text(target_query),
                {
                    'input_lineage': lineage,
                    'input_lineage_system_name': lineage_system_name
                }
            )
        ).mappings().one_or_none()

        if target is None:
            return None

        res = await session.execute(
            text(relationships_query),
            {'input_lineage_id': target['lineage_id']}
        )

        parents = []
        children = []
        for row in res.mappings().all():
            relative = LineageInfo(**{k: v for k, v in row.items() if k != 'relationship'})
            if row['relationship'] == 'parent':
                parents.append(relative)
            else:
                children.append(relative)

    return LineageRelationshipsInfo(
        lineage=LineageInfo(**target),
        parents=parents,
        children=children,
    )


async def get_sample_counts_by_lineage(where: str | None) -> List[LineageCountInfo]:
    sample_id_subquery = ''
    if where is not None:
        user_where_clause = parser.parse(where)
        sample_id_subquery = f'''
            where sl.{ColumnNames.sample_id} in (
                select s.id
                from {TableNames.samples} s
                left join {TableNames.geo_locations} gl on gl.id = s.{ColumnNames.geo_location_id}
                where {user_where_clause}
            )
        '''

    query = f'''
        select
            ls.{ColumnNames.lineage_system_name} as lineage_system_name,
            l.{ColumnNames.lineage_name} as lineage_name,
            count(distinct sl.{ColumnNames.sample_id}) as count1
        from {TableNames.samples_lineages} sl
        left join {TableNames.lineages} l on l.id = sl.{ColumnNames.lineage_id}
        left join {TableNames.lineage_systems} ls on ls.id = l.{ColumnNames.lineage_system_id}
        {sample_id_subquery}
        group by ls.{ColumnNames.lineage_system_name}, l.{ColumnNames.lineage_name}
        order by count1 desc
    '''
    async with get_async_session() as session:
        res = await session.execute(text(query))
        out_data = [
            LineageCountInfo(
                count=row['count1'],
                lineage=row['lineage_name'],
                lineage_system=row['lineage_system_name'],
            )
            for row in res.mappings().all()
        ]
    return out_data


async def get_abundances(where: str | None) -> List[LineageAbundanceInfo]:
    user_where_clause = ''
    if where is not None:
        user_where_clause = f'and ({parser.parse(where)})'

    query = f'''
        select
            sl.{ColumnNames.lineage_id} as lineage_id,
            l.{ColumnNames.lineage_name} as lineage_name,
            ls.{ColumnNames.lineage_system_name} as lineage_system_name,
            l.{ColumnNames.lineage_system_id} as lineage_system_id,
            sl.{ColumnNames.sample_id} as sample_id,
            s.{ColumnNames.accession} as accession,
            sl.{ColumnNames.abundance} as abundance
        from {TableNames.samples_lineages} sl
        inner join {TableNames.lineages} l on l.id = sl.{ColumnNames.lineage_id}
        inner join {TableNames.lineage_systems} ls on ls.id = l.{ColumnNames.lineage_system_id}
        inner join {TableNames.samples} s on s.id = sl.{ColumnNames.sample_id}
        left join {TableNames.geo_locations} gl on gl.id = s.{ColumnNames.geo_location_id}
        where sl.{ColumnNames.is_consensus_call} = false {user_where_clause}
    '''
    async with get_async_session() as session:
        res = await session.execute(text(query))
        out_data = [
            LineageAbundanceInfo(
                lineage_info=LineageInfo(
                    lineage_id=row['lineage_id'],
                    lineage_name=row['lineage_name'],
                    lineage_system_name=row['lineage_system_name'],
                    lineage_system_id=row['lineage_system_id'],
                ),
                sample_id=row['sample_id'],
                accession=row['accession'],
                abundance=row['abundance'],
            )
            for row in res.mappings().all()
        ]
    return out_data


async def get_abundance_summaries(where: str | None) -> List[LineageAbundanceSummaryInfo]:
    user_where_clause = ''
    if where is not None:
        user_where_clause = f'and ({parser.parse(where)})'

    query = f'''
        select
            l.{ColumnNames.lineage_name} as lineage_name,
            ls.{ColumnNames.lineage_system_name} as lineage_system_name,
            count(*) as sample_count,
            min(sl.{ColumnNames.abundance}) as abundance_min,
            percentile_cont(0.25) within group (order by sl.{ColumnNames.abundance}) as abundance_q1,
            percentile_cont(0.5) within group (order by sl.{ColumnNames.abundance}) as abundance_median,
            percentile_cont(0.75) within group (order by sl.{ColumnNames.abundance}) as abundance_q3,
            max(sl.{ColumnNames.abundance}) as abundance_max
        from {TableNames.samples_lineages} sl
        inner join {TableNames.lineages} l on l.id = sl.{ColumnNames.lineage_id}
        inner join {TableNames.lineage_systems} ls on ls.id = l.{ColumnNames.lineage_system_id}
        inner join {TableNames.samples} s on s.id = sl.{ColumnNames.sample_id}
        left join {TableNames.geo_locations} gl on gl.id = s.{ColumnNames.geo_location_id}
        where sl.{ColumnNames.is_consensus_call} = false {user_where_clause}
        group by l.{ColumnNames.lineage_name}, ls.{ColumnNames.lineage_system_name}
    '''
    async with get_async_session() as session:
        res = await session.execute(text(query))
        out_data = [LineageAbundanceSummaryInfo(**row) for row in res.mappings().all()]
    return out_data


async def get_abundance_summaries_by_collection_date(
    date_bin: DateBinOpt,
    days: int,
    where: str | None,
    max_span_days: int,
) -> Dict[str, List[LineageAbundanceSummaryInfo]]:
    user_where_clause = ''
    if where is not None:
        user_where_clause = f'and ({parser.parse(where)})'

    extract_clause = get_extract_clause(COLLECTION_DATE, date_bin, days)
    group_by_clause = get_group_by_clause(
        date_bin,
        [ColumnNames.lineage_name, ColumnNames.lineage_system_name]
    )
    order_by_clause = get_order_by_clause(date_bin)

    async with get_async_session() as session:
        res = await session.execute(
            text(
                f'''
                select
                {extract_clause},
                lineage_name,
                lineage_system_name,
                count(*) as samp_count,
                min(abundance) as min,
                percentile_cont(0.25) within group (order by abundance) as q1,
                percentile_cont(0.5) within group (order by abundance) as median,
                percentile_cont(0.75) within group (order by abundance) as q3,
                max(abundance) as max
                from(
                    select
                    *,
                    {MID_COLLECTION_DATE_CALCULATION}
                    from(
                        select
                        l.{ColumnNames.lineage_name},
                        ls.{ColumnNames.lineage_system_name},
                        sl.{ColumnNames.abundance},
                        collection_start_date,
                        collection_end_date,
                        collection_end_date - collection_start_date as collection_span
                        from {TableNames.samples_lineages} sl
                        inner join {TableNames.lineages} l on l.id = sl.{ColumnNames.lineage_id}
                        inner join {TableNames.lineage_systems} ls on ls.id = l.{ColumnNames.lineage_system_id}
                        inner join {TableNames.samples} s on s.id = sl.{ColumnNames.sample_id}
                        left join {TableNames.geo_locations} gl on gl.id = s.{ColumnNames.geo_location_id}
                        where sl.{ColumnNames.is_consensus_call} = false {user_where_clause}

                    )
                    where collection_span <= {max_span_days}
                )
                {group_by_clause}
                {order_by_clause}
                '''
            )
        )
    out_data = dict()
    for r in res:
        date = date_bin.format_iso_chunk(r[0], r[1])
        info = LineageAbundanceSummaryInfo(
            lineage_name=r[2],
            lineage_system_name=r[3],
            sample_count=r[4],
            abundance_min=r[5],
            abundance_q1=r[6],
            abundance_median=r[7],
            abundance_q3=r[8],
            abundance_max=r[9]
        )
        try:
            out_data[date].append(info)
        except KeyError:
            out_data[date] = [info]
    return out_data


async def get_lineage_counts_over_time(
    date_bin: DateBinOpt,
    days: int,
    where: str | None,
    max_span_days: int,
    days_before_today: int | None = None,
    lineage: str | None = None,
    lineage_system_name: str | None = None,
) -> Dict[str, List[LineageCountWithPrevalenceInfo]]:
    """
    Per-collection-date-bin sample counts per lineage over consensus lineage calls only, optionally
    restricted to a single lineage and/or to samples whose collection midpoint is within the last
    `days_before_today` days. A trailing '*' on `lineage` (e.g. 'XFG*') sums the lineage and all its
    descendants into one row per bin and lineage system, reported under the requested name.
    """
    user_where_clause = ''
    if where is not None:
        user_where_clause = f'and ({parser.parse(where)})'

    # The lineage restriction is applied to the final select, so the per-bin totals (and therefore
    # prevalence) stay over every lineage in the system. Use the `where` filter instead to narrow the
    # denominator too. A trailing '*' on `lineage` selects it plus all its descendants, which are then
    # summed into one row per bin and lineage system.
    is_wildcard = lineage is not None and parse_lineage_name(lineage)[1]
    query_params = {}
    selected_lineages_cte = ''
    lineage_clause = ''
    if lineage is not None or lineage_system_name is not None:
        lineage_ids_query, query_params = get_lineage_ids_query(lineage, lineage_system_name)
        selected_lineages_cte = f'selected_lineages as ({lineage_ids_query}),'
        lineage_clause = f'where {ColumnNames.lineage_id} in (select lineage_id from selected_lineages)'

    # Recency window: keep bins whose collection midpoint is no older than `days_before_today` days.
    # mid_collection_date is a column of the CTE, so this filters before the group-by.
    recency_clause = ''
    if days_before_today is not None:
        recency_clause = f'where mid_collection_date >= current_date - {days_before_today}'

    extract_clause = get_extract_clause(COLLECTION_DATE, date_bin, days)
    group_by_clause = get_group_by_clause(
        date_bin,
        [ColumnNames.lineage_id, ColumnNames.lineage_name, ColumnNames.lineage_system_name]
    )
    order_by_clause = get_order_by_clause(date_bin)

    match date_bin:
        case DateBinOpt.week | DateBinOpt.month:
            bin_cols = f'{YEAR}, {CHUNK}'
        case DateBinOpt.day:
            bin_cols = f'{BIN_END}, {BIN_START}'
        case _:
            raise NotImplementedError

    # Same column order either way, so the rows below are read positionally regardless.
    if is_wildcard:
        # total is identical on every row of a (bin, system) partition, so max() just carries it.
        final_select = f'''
        select
            {bin_cols},
            min({ColumnNames.lineage_name}) as {ColumnNames.lineage_name},
            {ColumnNames.lineage_system_name},
            sum(cnt)::bigint as cnt,
            max(total) as total
        from with_total
        {lineage_clause}
        group by {bin_cols}, {ColumnNames.lineage_system_name}
        '''
    else:
        final_select = f'''
        select
            {bin_cols},
            {ColumnNames.lineage_name},
            {ColumnNames.lineage_system_name},
            cnt,
            total
        from with_total
        {lineage_clause}
        '''

    query = f'''
        with {selected_lineages_cte}
        with_mid_date as (
            select
                sl.{ColumnNames.lineage_id},
                l.{ColumnNames.lineage_name},
                ls.{ColumnNames.lineage_system_name},
                {MID_COLLECTION_DATE_CALCULATION}
            from {TableNames.samples_lineages} sl
            inner join {TableNames.lineages} l on l.id = sl.{ColumnNames.lineage_id}
            inner join {TableNames.lineage_systems} ls on ls.id = l.{ColumnNames.lineage_system_id}
            inner join {TableNames.samples} s on s.id = sl.{ColumnNames.sample_id}
            left join {TableNames.geo_locations} gl on gl.id = s.{ColumnNames.geo_location_id}
            where sl.{ColumnNames.is_consensus_call} = true
                  and collection_end_date - collection_start_date <= {max_span_days}
                  {user_where_clause}
        ),
        binned as (
            select
                {extract_clause},
                {ColumnNames.lineage_id},
                {ColumnNames.lineage_name},
                {ColumnNames.lineage_system_name},
                count(*) as cnt
            from with_mid_date
            {recency_clause}
            {group_by_clause}
        ),
        with_total as (
            select
                {bin_cols},
                {ColumnNames.lineage_id},
                {ColumnNames.lineage_name},
                {ColumnNames.lineage_system_name},
                cnt,
                sum(cnt) over (partition by {bin_cols}, {ColumnNames.lineage_system_name}) as total
            from binned
        )
        {final_select}
        {order_by_clause}, cnt desc
    '''

    async with get_async_session() as session:
        res = await session.execute(text(query), query_params)

    out_data: Dict[str, List[LineageCountWithPrevalenceInfo]] = dict()
    for r in res:
        date = date_bin.format_iso_chunk(r[0], r[1])
        total = r[5]
        info = LineageCountWithPrevalenceInfo(
            count=r[4],
            lineage=lineage if is_wildcard else r[2],
            lineage_system=r[3],
            total=total,
            prevalence=(r[4] / total) if total else 0.0, # todo: this should be removed
        )
        out_data.setdefault(date, []).append(info)
    return out_data


async def get_mutation_incidence(
    lineage: str,
    lineage_system_name: str,
    change_bin: NtOrAa,
    prevalence_threshold: float,
    match_reference: bool,
    where: str | None
) -> Dict:
    user_where_clause = ''
    if where is not None:
        user_where_clause = f'and ({parser.parse(where)})'

    query_params = {
        'input_lineage': lineage,
        'input_lineage_system_name': lineage_system_name
    }

    async with get_async_session() as session:
        sample_count = await session.scalar(
            text(
                f'select count(distinct s.id)\n'
                f'from {TableNames.samples} s\n'
                f'left join {TableNames.samples_lineages} sl on sl.{ColumnNames.sample_id} = s.id\n'
                f'left join {TableNames.lineages} l on l.id = sl.{ColumnNames.lineage_id}\n'
                f'left join {TableNames.lineage_systems} ls on ls.id = l.{ColumnNames.lineage_system_id} \n'
                f'WHERE l.{ColumnNames.lineage_name} = :input_lineage and ls.{ColumnNames.lineage_system_name} = :input_lineage_system_name\n'
                f'{user_where_clause}'
            ), query_params
        )

        if not sample_count:
            return {'sample_count': 0, 'mutation_counts': {}}

        sample_subset_query = f"""
        select s.id as sample_id from {TableNames.samples} s
        inner join {TableNames.samples_lineages} sl ON sl.{ColumnNames.sample_id} = s.id
        inner join {TableNames.lineages} l on l.id = sl.{ColumnNames.lineage_id}
        inner join {TableNames.lineage_systems} ls on ls.id = l.{ColumnNames.lineage_system_id}
        where l.{ColumnNames.lineage_name} = :input_lineage and ls.{ColumnNames.lineage_system_name} = :input_lineage_system_name
        {user_where_clause}
        """

        if change_bin == NtOrAa.nt:
            not_reference = f'where {ColumnNames.ref_nt} <> {ColumnNames.alt_nt}'
            if match_reference:
                not_reference = ''

            res = await session.execute(
                text(f'''
                with sample_subset as (
                    {sample_subset_query}
                ),
                sample_subset_bm as (
                    select rb_build_agg(sample_id) as bm from sample_subset
                ),
                counted as (
                    select  a.{ColumnNames.ref_nt},
                            a.{ColumnNames.position_nt},
                            a.{ColumnNames.alt_nt},
                            a.{ColumnNames.region},
                            rb_and_cardinality(m.{ColumnNames.samples_present}, (select bm from sample_subset_bm)) as mutation_count
                    from {TableNames.cns_samples_by_allele} m
                    inner join {TableNames.alleles} a on a.id = m.{ColumnNames.allele_id}
                    {not_reference}
                )
                select *,
                        mutation_count / {sample_count}::decimal as mutation_prevalence
                from counted
                where mutation_count >= {prevalence_threshold} * {sample_count}
                '''
                ),
                query_params
            )
        else:
            not_reference = f'where {ColumnNames.ref_aa} <> {ColumnNames.alt_aa}'
            if match_reference:
                not_reference = ''
            res = await session.execute(
                text(f'''
                with sample_subset as (
                    {sample_subset_query}
                ),
                sample_subset_bm as (
                    select rb_build_agg(sample_id) as bm from sample_subset
                ),
                counted as (
                    select  aa.{ColumnNames.ref_aa},
                            aa.{ColumnNames.position_aa},
                            aa.{ColumnNames.alt_aa},
                            aa.{ColumnNames.gff_feature},
                            rb_and_cardinality(m.{ColumnNames.samples_present}, (select bm from sample_subset_bm)) as mutation_count
                    from {TableNames.cns_samples_by_amino_acid} m
                    inner join {TableNames.amino_acids} aa on aa.id = m.{ColumnNames.amino_acid_id}
                    {not_reference}
                )
                select *,
                        mutation_count / {sample_count}::decimal as mutation_prevalence
                from counted
                where mutation_count >= {prevalence_threshold} * {sample_count}
                '''
                ),
                query_params
            )
    out = defaultdict(list)
    for ref, pos, alt, region_or_gff, count, prevalence in res:
        out[region_or_gff].append({"ref": ref, "alt": alt, "pos": pos, "count": count, "prevalence": prevalence})
    return {'sample_count': sample_count, 'mutation_counts': out}


async def get_mutation_profile(
    lineage: str,
    lineage_system_name: str,
    where: str | None
) -> List['MutationProfileWithPrevalenceInfo']:
    user_where_clause = ''
    if where is not None:
        user_where_clause = f'and ({parser.parse(where)})'

    nt_list = ', '.join(f"'{c}'" for c in NUCLEOTIDE_CHARACTERS)

    query = f'''
        with sample_subset as (
            select s.id as sample_id from {TableNames.samples} s
            inner join {TableNames.samples_lineages} sl on sl.{ColumnNames.sample_id} = s.id
            inner join {TableNames.lineages} l on l.id = sl.{ColumnNames.lineage_id}
            inner join {TableNames.lineage_systems} ls on ls.id = l.{ColumnNames.lineage_system_id}
            where l.{ColumnNames.lineage_name} = :input_lineage
                  and ls.{ColumnNames.lineage_system_name} = :input_lineage_system_name
                  {user_where_clause}
        ),
        sample_subset_bm as (
            select rb_build_agg(sample_id) as bm from sample_subset
        ),
        per as (
            select a.{ColumnNames.region} as region,
                   a.{ColumnNames.ref_nt} as ref_nt,
                   a.{ColumnNames.alt_nt} as alt_nt,
                   rb_and_cardinality(m.{ColumnNames.samples_present}, (select bm from sample_subset_bm)) as card
            from {TableNames.cns_samples_by_allele} m
            inner join {TableNames.alleles} a on a.id = m.{ColumnNames.allele_id}
            where a.{ColumnNames.ref_nt} in ({nt_list}) and a.{ColumnNames.alt_nt} in ({nt_list})
        ),
        grouped as (
            select region, ref_nt, alt_nt, sum(card) as count
            from per
            group by region, ref_nt, alt_nt
            having sum(card) > 0
        )
        select
            region, ref_nt, alt_nt, count,
            sum(count) over (partition by region) as total,
            count::float / nullif(sum(count) over (partition by region), 0) as prevalence
        from grouped
    '''
    async with get_async_session() as session:
        results = await session.execute(
            text(query),
            {'input_lineage': lineage, 'input_lineage_system_name': lineage_system_name}
        )
        out_data = [MutationProfileWithPrevalenceInfo(**row) for row in results.mappings().all()]
    return out_data
