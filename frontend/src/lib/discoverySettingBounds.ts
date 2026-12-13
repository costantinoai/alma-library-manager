/**
 * The allowed range of each numeric Discovery setting.
 *
 * A copy of `DISCOVERY_SETTING_BOUNDS` in `src/alma/discovery/defaults.py`, the
 * one owner: the API refuses a value outside it. A backend test reads this file
 * and fails when the two differ, so change both together.
 */
export const DISCOVERY_SETTING_BOUNDS = {
  'weights.source_relevance': { min: 0, max: 1 },
  'weights.topic_score': { min: 0, max: 1 },
  'weights.text_similarity': { min: 0, max: 1 },
  'weights.author_affinity': { min: 0, max: 1 },
  'weights.journal_affinity': { min: 0, max: 1 },
  'weights.recency_boost': { min: 0, max: 1 },
  'weights.citation_quality': { min: 0, max: 1 },
  'weights.feedback_adj': { min: 0, max: 1 },
  'weights.preference_affinity': { min: 0, max: 1 },
  'limits.min_score': { min: 0, max: 100 },
  'limits.lane_deadline_seconds': { min: 5, max: 300 },
  'schedule.refresh_interval_hours': { min: 0, max: 168 },
  'schedule.feed_refresh_interval_hours': { min: 0, max: 168 },
  'monitor_defaults.author_per_refresh': { min: 1, max: 100 },
  'monitor_defaults.search_limit': { min: 1, max: 50 },
  'monitor_defaults.recency_years': { min: 0, max: 10 },
} as const

export type DiscoverySettingKey = keyof typeof DISCOVERY_SETTING_BOUNDS
