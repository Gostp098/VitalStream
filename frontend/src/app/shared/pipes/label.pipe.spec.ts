import { label, vitalLevel } from './label.pipe';

describe('label', () => {
  it('traduit les valeurs techniques connues', () => {
    expect(label('metric', 'heart_rate')).toBe('Fréquence cardiaque');
    expect(label('severity', 'CRITICAL')).toBe('Critique');
    expect(label('ward', 'medecine_generale')).toBe('Médecine générale');
    expect(label('source', 'zscore')).toBe('Z-score');
  });

  it('renvoie la valeur brute si elle est inconnue, un tiret si elle est vide', () => {
    expect(label('ward', 'neurologie')).toBe('neurologie');
    expect(label('metric', null)).toBe('—');
  });
});

describe('vitalLevel (seuils de config/thresholds.yaml)', () => {
  it('classe la fréquence cardiaque', () => {
    expect(vitalLevel('heart_rate', 80)).toBe('');
    expect(vitalLevel('heart_rate', 115)).toBe('vital-warning');
    expect(vitalLevel('heart_rate', 131)).toBe('vital-critical');
    expect(vitalLevel('heart_rate', 39)).toBe('vital-critical');
  });

  it('classe la SpO2 (borne basse seulement, valeur limite non alertée)', () => {
    expect(vitalLevel('spo2', 97)).toBe('');
    expect(vitalLevel('spo2', 92)).toBe('vital-warning');
    expect(vitalLevel('spo2', 90)).toBe('vital-warning');
    expect(vitalLevel('spo2', 87.8)).toBe('vital-critical');
  });

  it('ignore les valeurs absentes et les mesures sans seuil', () => {
    expect(vitalLevel('temperature', null)).toBe('');
    expect(vitalLevel('battery', 5)).toBe('');
  });
});
