// Build servi par nginx (docker compose) : l'API passe par le proxy /api du
// même origine, sans CORS ni port 8000 exposé au navigateur.
export const environment = {
  apiUrl: '/api' as string | null,
};
