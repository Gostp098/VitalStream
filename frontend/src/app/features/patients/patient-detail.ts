import { Component, computed, inject, input, signal, effect } from '@angular/core';
import { DecimalPipe } from '@angular/common';
import { RouterLink } from '@angular/router';
import { ApiService, PatientRow, PatientVitals } from '../../core/services/api';
import { ChartComponent } from '../../shared/charts/chart';
import { NEUTRAL, SEVERITY_COLORS, ago, utcTime } from '../../shared/charts/colors';
import { LabelPipe, label } from '../../shared/pipes/label.pipe';
import { RISK_LABELS } from './patients';

interface MetricChart { key: string; title: string; unit: string; config: any; count: number; }

const METRICS: { key: string; title: string; unit: string; series: { field: keyof PatientVitals['points'][0]; name: string; color: string }[] }[] = [
  { key: 'heart_rate', title: 'Fréquence cardiaque', unit: 'bpm', series: [{ field: 'heart_rate', name: 'FC moyenne', color: NEUTRAL.blue }] },
  { key: 'spo2', title: 'SpO₂', unit: '%', series: [{ field: 'spo2', name: 'SpO₂ moyenne', color: NEUTRAL.blue }] },
  { key: 'temperature', title: 'Température', unit: '°C', series: [{ field: 'temperature', name: 'Température moyenne', color: NEUTRAL.blue }] },
  { key: 'bp_sys', title: 'Tension artérielle', unit: 'mmHg', series: [
    { field: 'bp_sys', name: 'Systolique', color: NEUTRAL.blue }, { field: 'bp_dia', name: 'Diastolique', color: NEUTRAL.grey }] },
  { key: 'resp_rate', title: 'Fréquence respiratoire', unit: '/min', series: [{ field: 'resp_rate', name: 'FR moyenne', color: NEUTRAL.blue }] },
];

/** Dossier patient : courbes 1 h / 24 h avec seuils en pointillés et alertes posées sur la courbe. */
@Component({
  selector: 'app-patient-detail', standalone: true,
  imports: [RouterLink, DecimalPipe, LabelPipe, ChartComponent],
  template: `
<section class="page-stack">
  <a routerLink="/patients" class="back">← Patients</a>
  @if (error()) {
    <div class="notice is-error"><strong>Fiche indisponible</strong><span>{{ error() }}</span></div>
  }
  @if (patient(); as p) {
    <div class="page-intro">
      <div>
        <p class="eyebrow">{{ p.ward | label: 'ward' }} · {{ p.age }} ans · {{ p.sex === 'F' ? 'Femme' : 'Homme' }}</p>
        <h2>{{ p.patient_id }}</h2>
        <p>{{ p.alerts_total | number }} alertes dont {{ p.alerts_critical | number }} critiques ·
           dernière alerte {{ p.last_alert_ts ? ago(p.last_alert_ts) : 'aucune' }}</p>
      </div>
      <span class="status-pill" [class.critical]="p.risk === 'high'" [class.warning]="p.risk === 'moderate'" [class.ok]="p.risk === 'low'">Risque {{ riskLabels[p.risk].toLowerCase() }}</span>
    </div>
  }

  <div class="toolbar">
    <div class="segmented" role="group" aria-label="Période">
      @for (h of [1, 24]; track h) {
        <button type="button" [class.active]="hours() === h" [attr.aria-pressed]="hours() === h" (click)="hours.set(h)">{{ h === 1 ? '1 heure' : '24 heures' }}</button>
      }
    </div>
    <p class="legend-note"><span class="dash warn"></span> seuil d’avertissement <span class="dash crit"></span> seuil critique
      <span class="dot crit"></span> alerte critique <span class="dot warn"></span> avertissement · heures UTC, moyennes par minute</p>
  </div>

  @if (vitals(); as v) {
    @if (!v.points.length) {
      <div class="notice"><strong>Aucune mesure sur la période</strong><span>Élargissez à 24 heures ou vérifiez que le flux est actif (page Monitoring).</span></div>
    }
  }
  <div class="chart-grid">
    @for (c of charts(); track c.key) {
      <section class="panel">
        <div class="chart-head"><h3>{{ c.title }} <small>({{ c.unit }})</small></h3>
          @if (c.count) { <span class="status-pill critical">{{ c.count }} alerte(s)</span> }</div>
        <app-chart [config]="c.config" [height]="220" [label]="c.title + ' du patient'" />
      </section>
    }
  </div>
</section>`,
  styles: [`
    .back { color: var(--vs-primary); font-weight: 600; text-decoration: none; font-size: 13px; }
    .chart-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(420px, 1fr)); gap: var(--vs-space-4); }
    .chart-head { display: flex; justify-content: space-between; align-items: center; margin-bottom: 8px; }
    .chart-head small { color: var(--vs-text-muted); font-weight: 500; }
    .segmented { display: inline-flex; border: 1px solid var(--vs-border-strong); border-radius: 8px; overflow: hidden; }
    .segmented button { padding: 6px 14px; border: 0; background: var(--vs-surface); font: inherit; font-size: 13px; cursor: pointer; }
    .segmented button.active { background: var(--vs-primary); color: #fff; }
    .legend-note { color: var(--vs-text-muted); font-size: 12px; display: flex; align-items: center; gap: 6px; flex-wrap: wrap; }
    .dash { display: inline-block; width: 18px; border-top: 2px dashed; margin-left: 8px; }
    .dash.warn, .dot.warn { color: #EF8F00; } .dash.crit, .dot.crit { color: #C62828; }
    .dot { display: inline-block; width: 8px; height: 8px; border-radius: 50%; background: currentColor; margin-left: 8px; }
    @media (max-width: 600px) { .chart-grid { grid-template-columns: 1fr; } }
  `],
})
export class PatientDetail {
  private readonly api = inject(ApiService);
  readonly id = input.required<string>();          // paramètre de route (withComponentInputBinding)
  readonly hours = signal(1);
  readonly patient = signal<PatientRow & { sex: string } | null>(null);
  readonly vitals = signal<PatientVitals | null>(null);
  readonly error = signal('');
  readonly riskLabels = RISK_LABELS;
  readonly ago = ago;

  constructor() {
    effect(() => {
      const id = this.id();
      this.api.patient(id).subscribe({
        next: p => this.patient.set(p),
        error: e => this.error.set(e.status === 404 ? 'Patient introuvable dans votre périmètre.' : e.error?.detail || 'API indisponible'),
      });
    });
    effect(() => {
      const id = this.id(), hours = this.hours();
      this.api.patientVitals(id, hours).subscribe({ next: v => this.vitals.set(v), error: () => this.vitals.set(null) });
    });
  }

  readonly charts = computed<MetricChart[]>(() => {
    const v = this.vitals();
    if (!v) return [];
    const end = Date.now();
    const start = end - v.hours * 3600_000;
    return METRICS.map(m => {
      const datasets: any[] = m.series.map(s => ({
        type: 'line', label: s.name, borderColor: s.color, backgroundColor: s.color, borderWidth: 2,
        pointRadius: 0, tension: 0.2, spanGaps: false,
        data: v.points.map(p => ({ x: Date.parse(p.t), y: p[s.field] as number | null })),
      }));
      const t = v.thresholds[m.key];
      if (t) {
        for (const level of ['warning', 'critical'] as const) {
          for (const side of ['low', 'high'] as const) {
            const value = t[level][side];
            if (value === undefined) continue;
            datasets.push({
              type: 'line', label: '', borderColor: level === 'critical' ? SEVERITY_COLORS['CRITICAL'] : SEVERITY_COLORS['WARNING'],
              borderDash: [6, 4], borderWidth: 1.5, pointRadius: 0,
              data: [{ x: start, y: value }, { x: end, y: value }],
            });
          }
        }
      }
      const alerts = v.alerts.filter(a => a.metric === m.key);
      datasets.push({
        type: 'scatter', label: 'Alertes', pointRadius: 5, pointHoverRadius: 7,
        pointBackgroundColor: alerts.map(a => SEVERITY_COLORS[a.severity]), pointBorderColor: '#fff', borderWidth: 1,
        data: alerts.map(a => ({ x: Date.parse(a.ts), y: a.value, severity: a.severity, source: a.source })),
      });
      return {
        key: m.key, title: m.title, unit: m.unit, count: alerts.length,
        config: {
          type: 'line',
          data: { datasets },
          options: {
            parsing: false, normalized: true,
            interaction: { mode: 'nearest', intersect: false },
            plugins: {
              legend: { position: 'bottom', labels: { boxWidth: 12, filter: (item: any) => !!item.text } },
              tooltip: { callbacks: {
                title: (items: any[]) => items.length ? utcTime(items[0].parsed.x, true) + ' UTC' : '',
                label: (ctx: any) => ctx.dataset.type === 'scatter'
                  ? `${label('severity', ctx.raw.severity)} (${label('source', ctx.raw.source)}) : ${ctx.parsed.y} ${m.unit}`
                  : ctx.dataset.label ? `${ctx.dataset.label} : ${Math.round(ctx.parsed.y * 10) / 10} ${m.unit}` : '',
              } },
            },
            scales: {
              x: { type: 'linear', min: start, max: end, grid: { display: false },
                   ticks: { maxTicksLimit: 7, callback: (value: number) => utcTime(value, v.hours > 1) } },
              y: { grid: { color: NEUTRAL.grid }, title: { display: true, text: `${m.title} (${m.unit})` } },
            },
          },
        },
      };
    });
  });
}
