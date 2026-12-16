import { Component, computed, inject } from '@angular/core';
import { RouterLink, RouterLinkActive } from '@angular/router';
import { AuthService } from '../../../core/auth/auth';
import { LogoComponent } from '../logo/logo';

@Component({
  selector: 'app-sidebar',
  standalone: true,
  imports: [RouterLink, RouterLinkActive, LogoComponent],
  templateUrl: './sidebar.html',
  styleUrl: './sidebar.scss'
})
export class SidebarComponent {
  readonly auth = inject(AuthService);
  readonly navigationItems = computed(() => [
    { label: 'Tableau de bord', short: 'Accueil', icon: 'dashboard', route: '/dashboard' },
    { label: 'Patients', short: 'Patients', icon: 'patients', route: '/patients' },
    { label: 'Alertes', short: 'Alertes', icon: 'alerts', route: '/alerts' },
    { label: 'Monitoring', short: 'Constantes', icon: 'monitoring', route: '/monitoring' },
    ...(this.auth.user()?.role === 'admin' ? [{ label: 'Utilisateurs', short: 'Comptes', icon: 'users', route: '/admin/users' }] : [])
  ]);
}
