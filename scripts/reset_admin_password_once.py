"""One-time interactive password reset for the existing VitalStream admin."""

from getpass import getpass
from pathlib import Path
import sys


ADMIN_EMAIL = "admin@vitalstream.demo"


def main() -> int:
    # Import the backend's actual Mongo connection and PasswordHash instance.
    backend_dir = Path(__file__).resolve().parents[1] / "backend"
    sys.path.insert(0, str(backend_dir))

    try:
        from app.main import mongo, password_hash, users

        try:
            if users.database.name != "vitalstream":
                print("Échec : la base configurée n’est pas vitalstream.")
                return 1

            mongo.admin.command("ping")

            matches = list(
                users.find(
                    {"email": ADMIN_EMAIL},
                    {"_id": 1, "role": 1, "active": 1},
                ).limit(2)
            )
            if len(matches) != 1:
                print("Échec : le compte ciblé est absent ou ambigu.")
                return 1

            account = matches[0]
            if account.get("role") != "admin" or account.get("active") is not True:
                print("Échec : le compte n’est pas admin actif.")
                return 1

            new_password = getpass("Nouveau mot de passe (12 à 128 caractères) : ")
            confirmation = getpass("Confirmer le nouveau mot de passe : ")
            if not 12 <= len(new_password) <= 128 or new_password != confirmation:
                print("Échec : mot de passe invalide ou confirmation différente.")
                return 1

            new_hash = password_hash.hash(new_password)
            result = users.update_one(
                {
                    "_id": account["_id"],
                    "email": ADMIN_EMAIL,
                    "role": "admin",
                    "active": True,
                },
                {"$set": {"password_hash": new_hash}},
            )
            if result.matched_count != 1 or result.modified_count != 1:
                print("Échec : le mot de passe n’a pas été modifié.")
                return 1

            print("Réinitialisation réussie.")
            return 0
        finally:
            mongo.close()
    except Exception:
        # Deliberately do not print exceptions, input values, or hash material.
        print("Échec : opération interrompue.")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
