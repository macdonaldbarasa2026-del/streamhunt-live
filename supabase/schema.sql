-- StreamHunt Supabase schema.
-- Source of truth for FRESH scraped data (Postgres) + long-term archive.
-- Render keeps being the player/proxy; Cloudflare edge reads THIS database so
-- an opened card shows streams scraped seconds ago even when Render is cold.
--
-- Run once in Supabase SQL editor (idempotent). Keys are env vars only.

create extension if not exists pg_trgm;

-- ---------------------------------------------------------------------------
-- HOT TABLES (only fresh rows matter here; all history stays in snapshots)
-- ---------------------------------------------------------------------------

create table if not exists public.matches (
  id            text primary key,
  sport         text not null default '',
  league        text not null default '',
  league_slug   text not null default '',
  name          text not null default '',
  short_name    text not null default '',
  home          jsonb not null default '{}'::jsonb,
  away          jsonb not null default '{}'::jsonb,
  state         text not null default 'pre',
  status        text not null default '',
  start_time    text not null default '',
  venue         text not null default '',
  broadcasts    jsonb not null default '[]'::jsonb,
  espn_url      text not null default '',
  stream_match  text not null default 'none',
  updated_at    timestamptz not null default now()
);
create index if not exists matches_updated_idx on public.matches (updated_at desc);
create index if not exists matches_state_idx on public.matches (state);

create table if not exists public.streams (
  url           text primary key,
  title         text not null default '',
  logo          text not null default '',
  grp           text not null default '',
  country       text not null default '',
  user_agent    text not null default '',
  referer       text not null default '',
  clearkey      text not null default '',
  source        text not null default 'epic',
  verified      boolean not null default false,
  dead          boolean not null default false,
  health_score  numeric not null default 0,
  first_seen    timestamptz not null default now(),
  last_seen     timestamptz not null default now(),
  verified_at   timestamptz
);
create index if not exists streams_last_seen_idx on public.streams (last_seen desc);
create index if not exists streams_title_trgm on public.streams using gin (title gin_trgm_ops);

create table if not exists public.match_streams (
  match_id       text not null references public.matches(id) on delete cascade,
  stream_url     text not null, -- logical link: catalog URLs may not have a streams row yet

  stream_id      text not null default '',
  title          text not null default '',
  thumbnail_url  text not null default '',
  server         text not null default '',
  verified       boolean not null default false,
  score          integer not null default 0,
  last_seen      timestamptz not null default now(),
  primary key (match_id, stream_url)
);
create index if not exists match_streams_last_seen_idx on public.match_streams (last_seen desc);

-- ---------------------------------------------------------------------------
-- ARCHIVE TABLES (never expire — the "long time cache of previous data")
-- ---------------------------------------------------------------------------

create table if not exists public.feed_snapshots (
  id          bigint generated always as identity primary key,
  kind        text not null,
  payload     jsonb not null,
  created_at  timestamptz not null default now()
);
create index if not exists feed_snapshots_kind_idx on public.feed_snapshots (kind, created_at desc);

create table if not exists public.stream_health_events (
  id          bigint generated always as identity primary key,
  stream_url  text not null,
  match_id    text,
  event       text not null,
  detail      jsonb not null default '{}'::jsonb,
  created_at  timestamptz not null default now()
);
create index if not exists stream_health_created_idx on public.stream_health_events (created_at desc);

create table if not exists public.scrape_runs (
  id          bigint generated always as identity primary key,
  runner      text not null default 'scout',
  scraped     integer not null default 0,
  alive       integer not null default 0,
  added       integer not null default 0,
  pool_size   integer not null default 0,
  detail      jsonb not null default '{}'::jsonb,
  created_at  timestamptz not null default now()
);

-- ---------------------------------------------------------------------------
-- READ APIs used by the Cloudflare edge (anon key is enough; definer bypasses RLS)
-- ---------------------------------------------------------------------------

-- Fresh matches + only streams seen inside p_max_age_seconds. Stale fixtures
-- (not synced recently) and finished events are excluded automatically.
create or replace function public.get_feed(
  p_max_age_seconds integer default 120,
  p_state text default null,
  p_sport text default null,
  p_limit integer default 80
) returns jsonb
language sql
stable
security definer
set search_path = public
as $$
  with fresh as (
    select
      m.*,
      coalesce((
        select jsonb_agg(
                 jsonb_build_object(
                   'id', x.stream_id,
                   'title', x.title,
                   'thumbnailUrl', x.thumbnail_url,
                   'streamManifestUrl', x.stream_url,
                   'userAgent', s.user_agent,
                   'referer', s.referer,
                   'server', x.server,
                   'verified', x.verified
                 )
                 order by x.score desc, x.last_seen desc
               )
        from public.match_streams x
        join public.streams s on s.url = x.stream_url
        where x.match_id = m.id
          and x.last_seen > now() - (p_max_age_seconds || ' seconds')::interval
          and not s.dead
      ), '[]'::jsonb) as streams
    from public.matches m
    where m.updated_at > now() - (greatest(p_max_age_seconds, 300) || ' seconds')::interval
      and (p_state in ('finished', 'post', 'all') or m.state <> 'post')
      and (p_state is null or m.state = case
             when p_state = 'live' then 'in'
             when p_state = 'upcoming' then 'pre'
             when p_state = 'finished' then 'post'
             when p_state = 'all' then m.state
             else p_state end)
      and (p_sport is null or m.sport = lower(p_sport)
           or m.league_slug ilike '%' || p_sport || '%'
           or m.league ilike '%' || p_sport || '%')
  )
  select coalesce(jsonb_agg(
           jsonb_build_object(
             'id', id,
             'sport', sport,
             'league', league,
             'leagueSlug', league_slug,
             'name', name,
             'shortName', short_name,
             'homeTeam', home,
             'awayTeam', away,
             'state', state,
             'status', status,
             'startTime', start_time,
             'venue', venue,
             'broadcasts', broadcasts,
             'espnUrl', espn_url,
             'streams', streams,
             'streamMatch', stream_match
           )
           order by (state = 'in') desc, start_time
         ), '[]'::jsonb)
  from (select * from fresh order by (state = 'in') desc, start_time limit greatest(p_limit, 1)) t;
$$;

-- Latest archived snapshot of a non-match feed (empire / countries), only if
-- it is younger than p_max_age_seconds — otherwise edge falls back to KV.
create or replace function public.get_snapshot(
  p_kind text,
  p_max_age_seconds integer default 600
) returns jsonb
language sql
stable
security definer
set search_path = public
as $$
  with latest_snapshot as (
    select payload
    from public.feed_snapshots
    where kind = p_kind
      and created_at > now() - (greatest(coalesce(p_max_age_seconds, 600), 0) || ' seconds')::interval
    order by created_at desc
    limit 1
  ),
  base_items as (
    select elem as item
    from latest_snapshot s
    cross join lateral jsonb_array_elements(
      case
        when jsonb_typeof(s.payload) = 'array' then s.payload
        when jsonb_typeof(s.payload->'data') = 'array' then s.payload->'data'
        else '[]'::jsonb
      end
    ) as x(elem)
  ),
  scraped_items as (
    select
      s.url,
      s.last_seen,
      jsonb_build_object(
        'id', 'scraped-' || md5(s.url),
        'category', 'SPORTS',
        'title', coalesce(nullif(s.title, ''), 'Scraped sports stream'),
        'description', concat_ws(' • ', 'Fresh scraper link', nullif(s.title, '')),
        'thumbnailUrl', s.logo,
        'streamManifestUrl', s.url,
        'isLive', true,
        'country', s.country,
        'countryName', '',
        'userAgent', s.user_agent,
        'referer', s.referer,
        'clearkey', s.clearkey
      ) as item
    from public.streams s
    where p_kind = 'empire'
      and s.source = 'epic'
      and not s.dead
      and s.last_seen > now() - (greatest(coalesce(p_max_age_seconds, 600), 0) || ' seconds')::interval
  ),
  combined as (
    select item, 0 as source_rank, last_seen as sort_at
    from scraped_items
    union all
    select b.item, 1 as source_rank, null::timestamptz as sort_at
    from base_items b
    where not exists (
      select 1
      from scraped_items s
      where s.url = b.item->>'streamManifestUrl'
    )
  )
  select case
    when p_kind = 'empire' then case
      when exists (select 1 from latest_snapshot) or exists (select 1 from scraped_items)
        then coalesce(
          (select jsonb_agg(item order by source_rank, sort_at desc nulls last) from combined),
          '[]'::jsonb
        )
      else null
    end
    else (select payload from latest_snapshot)
  end;
$$;

-- ---------------------------------------------------------------------------
-- WRITE RPCs — Render uses the publishable (anon) key + a write token stored
-- in sh_config. No service-role key has to leave the dashboard.
-- ---------------------------------------------------------------------------
create table if not exists public.sh_config (
  key   text primary key,
  value text not null
);
alter table public.sh_config enable row level security;

create or replace function public.sh_check_token(p_token text) returns void
language plpgsql security definer set search_path = public
as $$
begin
  if p_token is null or not exists (
    select 1 from public.sh_config where key = 'write_token' and value = p_token
  ) then
    raise exception 'invalid write token';
  end if;
end $$;

create or replace function public.sh_upsert_streams(p_token text, p_rows jsonb) returns integer
language plpgsql security definer set search_path = public
as $$
begin
  perform public.sh_check_token(p_token);
  insert into public.streams (url, title, logo, grp, country, user_agent, referer, clearkey, source, verified, dead, last_seen, verified_at)
  select url, coalesce(title,''), coalesce(logo,''), coalesce(grp,''), coalesce(country,''),
         coalesce(user_agent,''), coalesce(referer,''), coalesce(clearkey,''),
         coalesce(source,'epic'), coalesce(verified,false), false,
         coalesce(last_seen, now()), coalesce(verified_at, now())
  from jsonb_to_recordset(p_rows) as x(
    url text, title text, logo text, grp text, country text, user_agent text,
    referer text, clearkey text, source text, verified boolean,
    last_seen timestamptz, verified_at timestamptz)
  on conflict (url) do update set
    title = excluded.title, logo = excluded.logo, grp = excluded.grp,
    country = excluded.country, user_agent = excluded.user_agent,
    referer = excluded.referer, clearkey = excluded.clearkey,
    source = excluded.source, verified = excluded.verified,
    dead = false, last_seen = excluded.last_seen, verified_at = excluded.verified_at;
  return coalesce(jsonb_array_length(p_rows), 0);
end $$;

create or replace function public.sh_sync_events(p_token text, p_matches jsonb, p_streams jsonb, p_links jsonb) returns integer
language plpgsql security definer set search_path = public
as $$
begin
  perform public.sh_check_token(p_token);
  insert into public.matches (id, sport, league, league_slug, name, short_name, home, away,
    state, status, start_time, venue, broadcasts, espn_url, stream_match, updated_at)
  select id, coalesce(sport,''), coalesce(league,''), coalesce(league_slug,''), coalesce(name,''),
    coalesce(short_name,''), coalesce(home,'{}'::jsonb), coalesce(away,'{}'::jsonb),
    coalesce(state,'pre'), coalesce(status,''), coalesce(start_time,''), coalesce(venue,''),
    coalesce(broadcasts,'[]'::jsonb), coalesce(espn_url,''), coalesce(stream_match,'none'), now()
  from jsonb_to_recordset(p_matches) as x(
    id text, sport text, league text, league_slug text, name text, short_name text,
    home jsonb, away jsonb, state text, status text, start_time text, venue text,
    broadcasts jsonb, espn_url text, stream_match text)
  on conflict (id) do update set
    sport = excluded.sport, league = excluded.league, league_slug = excluded.league_slug,
    name = excluded.name, short_name = excluded.short_name, home = excluded.home,
    away = excluded.away, state = excluded.state, status = excluded.status,
    start_time = excluded.start_time, venue = excluded.venue,
    broadcasts = excluded.broadcasts, espn_url = excluded.espn_url,
    stream_match = excluded.stream_match, updated_at = now();

  insert into public.streams (url, title, logo, user_agent, referer, source, last_seen)
  select url, coalesce(title,''), coalesce(logo,''), coalesce(user_agent,''),
         coalesce(referer,''), coalesce(source,'catalog'), now()
  from jsonb_to_recordset(p_streams) as x(
    url text, title text, logo text, user_agent text, referer text, source text)
  on conflict (url) do update set
    title = excluded.title, logo = excluded.logo,
    user_agent = excluded.user_agent, referer = excluded.referer,
    last_seen = excluded.last_seen;

  insert into public.match_streams (match_id, stream_url, stream_id, title, thumbnail_url,
    server, verified, score, last_seen)
  select match_id, stream_url, coalesce(stream_id,''), coalesce(title,''),
         coalesce(thumbnail_url,''), coalesce(server,''), coalesce(verified,false),
         coalesce(score,0), now()
  from jsonb_to_recordset(p_links) as x(
    match_id text, stream_url text, stream_id text, title text, thumbnail_url text,
    server text, verified boolean, score integer)
  on conflict (match_id, stream_url) do update set
    stream_id = excluded.stream_id, title = excluded.title,
    thumbnail_url = excluded.thumbnail_url, server = excluded.server,
    verified = excluded.verified, score = excluded.score, last_seen = now();
  return coalesce(jsonb_array_length(p_links), 0);
end $$;

create or replace function public.sh_record_health(p_token text, p_url text, p_event text, p_detail jsonb) returns void
language plpgsql security definer set search_path = public
as $$
begin
  perform public.sh_check_token(p_token);
  insert into public.stream_health_events (stream_url, event, detail)
  values (p_url, p_event, coalesce(p_detail, '{}'::jsonb));
end $$;

create or replace function public.sh_save_snapshot(p_token text, p_kind text, p_payload jsonb) returns void
language plpgsql security definer set search_path = public
as $$
begin
  perform public.sh_check_token(p_token);
  insert into public.feed_snapshots (kind, payload) values (p_kind, p_payload);
end $$;

create or replace function public.sh_record_scrape(p_token text, p_detail jsonb) returns void
language plpgsql security definer set search_path = public
as $$
begin
  perform public.sh_check_token(p_token);
  insert into public.scrape_runs (detail) values (coalesce(p_detail, '{}'::jsonb));
end $$;

grant execute on function public.get_feed(integer, text, text, integer) to anon, authenticated, service_role;
grant execute on function public.get_snapshot(text, integer) to anon, authenticated, service_role;
grant execute on function public.sh_check_token(text) to anon, authenticated, service_role;
grant execute on function public.sh_upsert_streams(text, jsonb) to anon, authenticated, service_role;
grant execute on function public.sh_sync_events(text, jsonb, jsonb, jsonb) to anon, authenticated, service_role;
grant execute on function public.sh_record_health(text, text, text, jsonb) to anon, authenticated, service_role;
grant execute on function public.sh_save_snapshot(text, text, jsonb) to anon, authenticated, service_role;
grant execute on function public.sh_record_scrape(text, jsonb) to anon, authenticated, service_role;

-- ---------------------------------------------------------------------------
-- SECURITY: public may only READ through the two functions above.
-- Writes happen with the service_role key (Render backend), which bypasses RLS.
-- ---------------------------------------------------------------------------
alter table public.matches enable row level security;
alter table public.streams enable row level security;
alter table public.match_streams enable row level security;
alter table public.feed_snapshots enable row level security;
alter table public.stream_health_events enable row level security;
alter table public.scrape_runs enable row level security;

-- Realtime: browsers can subscribe to these and re-render the instant a new
-- stream is attached, with no 90-second poll.
do $$
begin
  alter publication supabase_realtime add table public.matches;
exception when duplicate_object then null;
end $$;
do $$
begin
  alter publication supabase_realtime add table public.streams;
exception when duplicate_object then null;
end $$;
do $$
begin
  alter publication supabase_realtime add table public.match_streams;
exception when duplicate_object then null;
end $$;
