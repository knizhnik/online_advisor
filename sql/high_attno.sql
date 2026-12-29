-- Upper plan nodes refer to columns of their input by position (varattno), while
-- the table column number is in varattnosyn. The latter can exceed the size of
-- the fixed column set, or be negative for system columns.
set client_min_messages = warning;
create extension if not exists online_advisor;
reset client_min_messages;

-- load the library in this session and forget proposals of other tests
select count(*) >= 0 from propose_statistics(true, true);

do $$
begin
	execute (select 'create table wide(' || string_agg(format('c%s integer', i), ',' order by i) || ')'
			 from generate_series(1, 900) i);
end $$;
insert into wide(c1, c2, c127, c128, c897, c898)
	select i%100, i%100, i%100, i%100, i%100, i%100 from generate_series(1, 1000) i;
vacuum analyze wide;

set max_parallel_workers_per_gather = 0;
set enable_nestloop = off;
set enable_hashjoin = off;

-- columns which do not fit in the set are ignored
select count(*) from wide a join wide b on a.c897 = b.c897 and a.c898 = b.c898;
select count(*) from wide a join wide b on a.c127 = b.c127 and a.c128 = b.c128;
-- system columns are ignored
select count(*) from wide a join wide b on a.ctid = b.ctid and a.c1 = b.c1;
select n_called, create_statistics from proposed_statistics;

-- the same with hash join
set enable_hashjoin = on;
set enable_mergejoin = off;
select count(*) from wide a join wide b on a.c897 = b.c897 and a.c898 = b.c898;
select n_called, create_statistics from proposed_statistics;

-- columns which fit are still proposed
select count(*) from wide a join wide b on a.c1 = b.c1 and a.c2 = b.c2;
select count(*) from wide a join wide b on a.c2 = b.c2 and a.c127 = b.c127;
select create_statistics from propose_statistics(false) order by 1;

drop table wide;
