
import os
import subprocess
import sys
import unittest
from pathlib import Path


PROJECT_DIR = Path(__file__).resolve().parents[1]

VERIFY_SCRIPT = (
    PROJECT_DIR / "integration" / "verify_pipeline.py"
)


class TestEndToEndPipeline(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        """Vérifie que Docker est disponible."""
        try:
            result = subprocess.run(
                ["docker", "version"],
                capture_output=True,
                text=True,
                timeout=15
            )

            if result.returncode != 0:
                raise unittest.SkipTest(
                    "Docker n'est pas disponible."
                )

        except (
            FileNotFoundError,
            subprocess.TimeoutExpired
        ):
            raise unittest.SkipTest(
                "Docker est inaccessible."
            )

    def test_verification_pipeline(self):
        """Vérifie l'ensemble de la chaîne Big Data."""

        self.assertTrue(
            VERIFY_SCRIPT.exists(),
            "Le fichier verify_pipeline.py est introuvable."
        )

        # Préparer l'environnement du processus secondaire.
        child_env = os.environ.copy()

        for key in list(child_env):
            if (
                key.startswith("COV_CORE_")
                or key.startswith("COVERAGE_")
            ):
                child_env.pop(key, None)

        # Exécuter le vérificateur E2E.
        result = subprocess.run(
            [
                sys.executable,
                str(VERIFY_SCRIPT)
            ],
            cwd=PROJECT_DIR,
            capture_output=True,
            text=True,
            timeout=300,
            env=child_env
        )

        output = result.stdout + result.stderr

        print(output)

        self.assertEqual(
            result.returncode,
            0,
            msg="La vérification E2E a échoué."
        )

        self.assertIn(
            "VERIFICATION E2E : SUCCES",
            output
        )


if __name__ == "__main__":
    unittest.main()
