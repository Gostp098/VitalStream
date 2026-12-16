import { Pipe, PipeTransform } from '@angular/core';

/** Libellés français des valeurs techniques renvoyées par l'API. */
export const LABELS = {
  metric: {
    heart_rate: 'Fréquence cardiaque',
    spo2: 'SpO₂',
    temperature: 'Température',
    bp_sys: 'TA systolique',
    bp_dia: 'TA diastolique',
    resp_rate: 'Fréq. respiratoire',
  },
  unit: {
    heart_rate: 'bpm',
    spo2: '%',
    temperature: '°C',
    bp_sys: 'mmHg',
    bp_dia: 'mmHg',
    resp_rate: '/min',
  },
  severity: { CRITICAL: 'Critique', WARNING: 'Avertissement' },
  ward: {
    cardiologie: 'Cardiologie',
    reanimation: 'Réanimation',
    urgences: 'Urgences',
    pediatrie: 'Pédiatrie',
    medecine_generale: 'Médecine générale',
    bloc_operatoire: 'Bloc opératoire',
  },
  source: { rule: 'Seuil', zscore: 'Z-score' },
  window: { '1m': '1 min', '5m': '5 min' },
} as const;

export type LabelKind = keyof typeof LABELS;

/**
 * Seuils d'avertissement et critiques, repris de config/thresholds.yaml
 * (indicatifs, non cliniques) pour signaler les valeurs hors norme à l'écran.
 */
const THRESHOLDS: Record<string, { warning: [number, number]; critical: [number, number] }> = {
  heart_rate: { warning: [50, 110], critical: [40, 130] },
  spo2: { warning: [94, Infinity], critical: [90, Infinity] },
  temperature: { warning: [35.5, 38.0], critical: [35.0, 39.5] },
  bp_sys: { warning: [95, 160], critical: [85, 180] },
  resp_rate: { warning: [10, 24], critical: [8, 30] },
};

/** Classe CSS d'une valeur : '', 'vital-warning' ou 'vital-critical'. */
export function vitalLevel(metric: string, value: unknown): string {
  const t = THRESHOLDS[metric];
  const v = typeof value === 'number' ? value : Number(value);
  if (!t || value === null || value === undefined || Number.isNaN(v)) return '';
  if (v < t.critical[0] || v > t.critical[1]) return 'vital-critical';
  if (v < t.warning[0] || v > t.warning[1]) return 'vital-warning';
  return '';
}

@Pipe({ name: 'vitalLevel', standalone: true })
export class VitalLevelPipe implements PipeTransform {
  transform(value: unknown, metric: string): string {
    return vitalLevel(metric, value);
  }
}

export function label(kind: LabelKind, value: unknown): string {
  if (value === null || value === undefined || value === '') return '—';
  return (LABELS[kind] as Record<string, string>)[String(value)] ?? String(value);
}

@Pipe({ name: 'label', standalone: true })
export class LabelPipe implements PipeTransform {
  transform(value: unknown, kind: LabelKind): string {
    return label(kind, value);
  }
}
