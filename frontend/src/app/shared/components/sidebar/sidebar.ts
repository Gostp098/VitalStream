import { Component, computed, inject } from '@angular/core';
import { RouterLink, RouterLinkActive } from '@angular/router';
import { AuthService } from '../../../core/auth/auth';

@Component({
  selector: 'app-sidebar',
  standalone: true,
  imports: [RouterLink, RouterLinkActive],
  templateUrl: './sidebar.html',
  styleUrl: './sidebar.scss'
})
export class SidebarComponent {
  readonly auth = inject(AuthService);
  readonly navigationItems = computed(() => [
    { label: 'Dashboard', icon: 'layout-dashboard', route: '/dashboard' },
    { label: 'Patients', icon: 'users', route: '/patients' },
    { label: 'Alertes', icon: 'bell', route: '/alerts' },
    { label: 'Monitoring', icon: 'activity', route: '/monitoring' },
    ...(this.auth.user()?.role === 'admin' ? [{ label: 'Utilisateurs', icon: 'shield', route: '/admin/users' }] : [])
  ]);

}
