/**
 * Code couleur commun avec le dashboard Kibana (scripts/build_kibana_dashboard.py) :
 * rouge = critique, orange = avertissement, bleu/gris = neutre ; une couleur fixe par service.
 */
export const SEVERITY_COLORS: Record<string, string> = { CRITICAL: '#C62828', WARNING: '#EF8F00' };
export const NEUTRAL = { blue: '#6092C0', grey: '#98A2B3', grid: '#e2e8f0', text: '#64748b' };
export const WARD_COLORS: Record<string, string> = {
  cardiologie: '#6092C0',
  reanimation: '#54B399',
  urgences: '#9170B8',
  pediatrie: '#98A2B3',
  medecine_generale: '#1D4E89',
  bloc_operatoire: '#B9A888',
};

/** Format court des heures UTC (les données et Kibana sont en UTC). */
export function utcTime(value: number | string, withDate = false): string {
  const d = new Date(value);
  const hh = String(d.getUTCHours()).padStart(2, '0');
  const mm = String(d.getUTCMinutes()).padStart(2, '0');
  if (!withDate) return `${hh}:${mm}`;
  return `${String(d.getUTCDate()).padStart(2, '0')}/${String(d.getUTCMonth() + 1).padStart(2, '0')} ${hh}:${mm}`;
}

/** « il y a 3 min », « il y a 2 h », « il y a 4 j ». */
export function ago(iso: string | null | undefined): string {
  if (!iso) return '—';
  const s = Math.max(0, (Date.now() - new Date(iso).getTime()) / 1000);
  if (s < 60) return `il y a ${Math.round(s)} s`;
  if (s < 3600) return `il y a ${Math.round(s / 60)} min`;
  if (s < 86400) return `il y a ${Math.round(s / 3600)} h`;
  return `il y a ${Math.round(s / 86400)} j`;
}
