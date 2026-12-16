import { Component, ElementRef, OnDestroy, afterNextRender, effect, input, viewChild } from '@angular/core';
import { Chart, ChartConfiguration, registerables } from 'chart.js';

Chart.register(...registerables);
Chart.defaults.font.family = "'Inter', system-ui, -apple-system, 'Segoe UI', Roboto, sans-serif";
Chart.defaults.font.size = 11;
Chart.defaults.color = '#64748b';

/**
 * Graphique Chart.js. Rendu uniquement dans le navigateur (afterNextRender) : rien côté
 * prérendu serveur. Une nouvelle configuration met à jour le graphique existant.
 */
@Component({
  selector: 'app-chart',
  standalone: true,
  template: `<div class="chart-box" [style.height.px]="height()"><canvas #canvas role="img" [attr.aria-label]="label()"></canvas></div>`,
  styles: [`.chart-box { position: relative; width: 100%; }`],
})
export class ChartComponent implements OnDestroy {
  readonly config = input.required<ChartConfiguration<any, any, any>>();
  readonly height = input(260);
  readonly label = input('Graphique');
  private readonly canvas = viewChild.required<ElementRef<HTMLCanvasElement>>('canvas');
  private chart?: Chart;
  private rendered = false;

  constructor() {
    afterNextRender(() => { this.rendered = true; this.draw(this.config()); });
    effect(() => { const cfg = this.config(); if (this.rendered) this.draw(cfg); });
  }

  private draw(cfg: ChartConfiguration<any, any, any>): void {
    // Recréation à chaque nouvelle configuration : remplacer data/options d'un graphique
    // existant perdait les options par défaut et laissait des barres non dessinées.
    this.chart?.destroy();
    this.chart = new Chart(this.canvas().nativeElement, {
      ...cfg,
      options: { responsive: true, maintainAspectRatio: false, animation: false, ...cfg.options },
    });
  }

  ngOnDestroy(): void {
    this.chart?.destroy();
  }
}
