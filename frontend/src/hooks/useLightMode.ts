import { useBootstrap } from '@/hooks/useBootstrap'

/**
 * True when ALMa runs in light mode (task 101): no AI and no heavy compute.
 * Every AI or heavy-compute surface (AI settings, vector weights, embedding
 * coverage, vector statistics) checks this ONE flag and is not rendered, so
 * light mode never shows a control or a gauge for work that does not run.
 * Read from the bootstrap payload, which every page already has.
 */
export function useLightMode(): boolean {
  const { data } = useBootstrap()
  return data?.compute?.profile === 'light'
}
