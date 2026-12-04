-- Synthetic data for load tests ONLY. Run against a scratch DB (bf_load), never production.
INSERT INTO businesses (domain, original_url, normalized_domain, business_name, status)
SELECT 'tgt'||g||'.test', 'https://tgt'||g||'.test', 'tgt'||g||'.test', 'T'||g, 'ready' FROM generate_series(1,12) g;
INSERT INTO backlink_records (business_id, source_url, destination_url, source_domain, destination_domain, anchor_text,
   link_type, is_nofollow, first_seen, last_seen, fingerprint, normalized_source_url, status, is_dofollow, placement)
SELECT b.id, 'https://ref'||(n%20000)||'.example/p/'||n, 'https://'||b.domain||'/', 'ref'||(n%20000)||'.example', b.domain,
   'anchor '||(n%97), 'href', n%5=0, now()-(n||' seconds')::interval, now()-(n||' seconds')::interval,
   md5(b.id||'-'||n)||md5(n||'-'||b.id), 'https://ref'||(n%20000)||'.example/p/'||n, 'active', n%5<>0, 'CONTENT'
FROM businesses b, generate_series(1,125000) n;
INSERT INTO referring_domains (business_id, referring_domain, backlinks_count, dofollow_count, first_seen, last_seen)
SELECT business_id, source_domain, count(*), count(*) FILTER (WHERE NOT is_nofollow), min(first_seen), max(last_seen)
FROM backlink_records GROUP BY 1,2;
UPDATE businesses b SET backlink_count=(SELECT count(*) FROM backlink_records WHERE business_id=b.id),
  referring_domain_count=(SELECT count(*) FROM referring_domains WHERE business_id=b.id);
INSERT INTO crawl_queue (business_id, url, canonical_url, referring_domain, provider, priority, depth, status, next_crawl_at, first_discovered_at)
SELECT b.id, 'https://q'||(n%3000)||'.example/page/'||n, 'https://q'||(n%3000)||'.example/page/'||n, 'q'||(n%3000)||'.example', 'crawlee',
  50, 1, 'pending', now()-interval '1 hour', now()
FROM businesses b, generate_series(1,30000) n;
INSERT INTO business_target_domains (business_id, domain) SELECT id, domain FROM businesses ON CONFLICT DO NOTHING;
ANALYZE;
