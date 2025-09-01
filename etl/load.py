"""
ETL - LOAD
Chargement des données transformées dans PostgreSQL
Met à jour les scores calculés dans les tables existantes
"""

import pandas as pd
import psycopg2
from psycopg2.extras import execute_batch
import os
from dotenv import load_dotenv
from pathlib import Path
from datetime import datetime
import json

load_dotenv()

class DataLoader:
    def __init__(self):
        """Initialise le loader avec la connexion PostgreSQL"""
        self.connection_params = {
            'host': os.getenv('DB_HOST', 'localhost'),
            'port': os.getenv('DB_PORT', '5432'),
            'database': os.getenv('DB_NAME', 'pokemon_db'),
            'user': os.getenv('DB_USER', 'postgres'),
            'password': os.getenv('DB_PASSWORD', 'postgres')
        }
        self.conn = None
        self.processed_dir = Path('data/processed')
        self.backup_dir = Path('data/backups')
        self.backup_dir.mkdir(parents=True, exist_ok=True)
        
    def connect(self):
        """Établit la connexion à PostgreSQL"""
        try:
            print("Connexion à PostgreSQL...")
            self.conn = psycopg2.connect(**self.connection_params)
            self.conn.autocommit = False  # Pour gérer les transactions
            print("Connexion établie!")
            return True
        except Exception as e:
            print(f"Erreur de connexion: {e}")
            return False
    
    def load_latest_transformed_data(self):
        """Charge les données transformées les plus récentes"""
        print("Chargement des données transformées...")
        
        data = {}
        files_found = {}
        
        # Chercher les fichiers CSV transformés les plus récents
        for csv_file in self.processed_dir.glob("*_transformed_*.csv"):
            if "_metadata.json" not in str(csv_file):
                # Extraire le nom de base
                base_name = csv_file.stem.split('_transformed_')[0]
                
                if base_name not in files_found or csv_file.stat().st_mtime > files_found[base_name].stat().st_mtime:
                    files_found[base_name] = csv_file
        
        # Charger les fichiers
        for name, file_path in files_found.items():
            data[name] = pd.read_csv(file_path)
            print(f"{name}: {len(data[name])} lignes chargées")
        
        return data
    
    def backup_current_scores(self):
        """Sauvegarde les scores actuels avant mise à jour"""
        print("\nSauvegarde des scores actuels...")
        
        cursor = self.conn.cursor()
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        
        try:
            # Backup des scores Pokémon
            cursor.execute("SELECT pokemon_id, pokename, pokemon_score FROM fact_pokemon")
            pokemon_backup = pd.DataFrame(cursor.fetchall(), 
                                         columns=['pokemon_id', 'pokename', 'pokemon_score'])
            
            pokemon_backup_path = self.backup_dir / f"pokemon_scores_backup_{timestamp}.csv"
            pokemon_backup.to_csv(pokemon_backup_path, index=False)
            print(f"Scores Pokémon sauvegardés: {pokemon_backup_path}")
            
            # Backup des scores Dresseurs
            cursor.execute("SELECT trainer_id, trainer_name, trainer_score FROM dim_trainer")
            trainer_backup = pd.DataFrame(cursor.fetchall(),
                                         columns=['trainer_id', 'trainer_name', 'trainer_score'])
            
            trainer_backup_path = self.backup_dir / f"trainer_scores_backup_{timestamp}.csv"
            trainer_backup.to_csv(trainer_backup_path, index=False)
            print(f"Scores Dresseurs sauvegardés: {trainer_backup_path}")
            
            return True
            
        except Exception as e:
            print(f"Erreur lors du backup: {e}")
            return False
    
    def update_pokemon_scores(self, pokemon_df):
        """Met à jour les scores des Pokémon dans la base"""
        print("\nMise à jour des scores Pokémon...")
        
        cursor = self.conn.cursor()
        updated_count = 0
        not_found_count = 0
        
        try:
            # Préparer les données pour la mise à jour
            updates = []
            
            for _, row in pokemon_df.iterrows():
                if 'pokemon_score_calculated' in row and pd.notna(row['pokemon_score_calculated']):
                    # Essayer de matcher par nom
                    pokename = row.get('pokename')
                    score = float(row['pokemon_score_calculated'])
                    
                    if pokename:
                        updates.append((score, pokename))
            
            # Mise à jour en batch
            if updates:
                execute_batch(
                    cursor,
                    """
                    UPDATE fact_pokemon 
                    SET pokemon_score = %s,
                        updated_at = CURRENT_TIMESTAMP
                    WHERE pokename = %s
                    """,
                    updates,
                    page_size=100
                )
                
                updated_count = cursor.rowcount
                
            print(f"{updated_count} Pokémon mis à jour")
            
            # Vérifier s'il y a des Pokémon non trouvés
            cursor.execute("SELECT COUNT(*) FROM fact_pokemon WHERE pokemon_score = 0 OR pokemon_score IS NULL")
            not_scored = cursor.fetchone()[0]
            if not_scored > 0:
                print(f"{not_scored} Pokémon sans score (peut-être nouveaux)")
            
            # Statistiques après mise à jour
            cursor.execute("""
                SELECT 
                    AVG(pokemon_score) as avg_score,
                    MIN(pokemon_score) as min_score,
                    MAX(pokemon_score) as max_score,
                    COUNT(*) as total
                FROM fact_pokemon
                WHERE pokemon_score IS NOT NULL AND pokemon_score > 0
            """)
            
            stats = cursor.fetchone()
            print(f"\nStatistiques après mise à jour:")
            print(f"Moyenne: {stats[0]:.2f}")
            print(f"Min: {stats[1]:.2f}")
            print(f"Max: {stats[2]:.2f}")
            print(f"Total avec score: {stats[3]}")
            
            return True
            
        except Exception as e:
            print(f"Erreur lors de la mise à jour: {e}")
            self.conn.rollback()
            return False
    
    def update_trainer_scores(self, trainers_df):
        """Met à jour les scores des dresseurs dans la base"""
        print("\nMise à jour des scores Dresseurs...")
        
        cursor = self.conn.cursor()
        updated_count = 0
        
        try:
            # Préparer les données pour la mise à jour
            updates = []
            
            for _, row in trainers_df.iterrows():
                if 'trainer_score_calculated' in row and pd.notna(row['trainer_score_calculated']):
                    trainer_name = row.get('trainer_name')
                    score = float(row['trainer_score_calculated'])
                    
                    if trainer_name and score > 0:  # Ne mettre à jour que les dresseurs avec équipe
                        updates.append((score, trainer_name))
            
            # Mise à jour en batch
            if updates:
                execute_batch(
                    cursor,
                    """
                    UPDATE dim_trainer 
                    SET trainer_score = %s,
                        updated_at = CURRENT_TIMESTAMP
                    WHERE trainer_name = %s
                    """,
                    updates,
                    page_size=100
                )
                
                updated_count = cursor.rowcount
                
            print(f"{updated_count} Dresseurs mis à jour")
            
            # Statistiques après mise à jour
            cursor.execute("""
                SELECT 
                    AVG(trainer_score) as avg_score,
                    MIN(trainer_score) as min_score,
                    MAX(trainer_score) as max_score,
                    COUNT(*) as total
                FROM dim_trainer
                WHERE trainer_score IS NOT NULL AND trainer_score > 0
            """)
            
            stats = cursor.fetchone()
            if stats[3] > 0:
                print(f"\nStatistiques après mise à jour:")
                print(f"Moyenne: {stats[0]:.2f}")
                print(f"Min: {stats[1]:.2f}")
                print(f"Max: {stats[2]:.2f}")
                print(f"Total avec score: {stats[3]}")
            
            return True
            
        except Exception as e:
            print(f"Erreur lors de la mise à jour: {e}")
            self.conn.rollback()
            return False
    
    def add_missing_columns_if_needed(self):
        """Ajoute les colonnes manquantes si nécessaire"""
        print("\nVérification de la structure des tables...")
        
        cursor = self.conn.cursor()
        
        try:
            # Vérifier si la colonne updated_at existe
            cursor.execute("""
                SELECT column_name 
                FROM information_schema.columns 
                WHERE table_name = 'fact_pokemon' 
                AND column_name = 'updated_at'
            """)
            
            if not cursor.fetchone():
                print("  • Ajout de la colonne updated_at dans fact_pokemon...")
                cursor.execute("""
                    ALTER TABLE fact_pokemon 
                    ADD COLUMN IF NOT EXISTS updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                """)
            
            cursor.execute("""
                SELECT column_name 
                FROM information_schema.columns 
                WHERE table_name = 'dim_trainer' 
                AND column_name = 'updated_at'
            """)
            
            if not cursor.fetchone():
                print("  • Ajout de la colonne updated_at dans dim_trainer...")
                cursor.execute("""
                    ALTER TABLE dim_trainer 
                    ADD COLUMN IF NOT EXISTS updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                """)
            
            self.conn.commit()
            print("Structure des tables vérifiée")
            return True
            
        except Exception as e:
            print(f"Erreur lors de la vérification: {e}")
            self.conn.rollback()
            return False
    
    def verify_load(self):
        """Vérifie que le chargement s'est bien passé"""
        print("\nVérification du chargement...")
        
        cursor = self.conn.cursor()
        
        # Vérifier les Pokémon
        cursor.execute("""
            SELECT 
                COUNT(*) as total,
                COUNT(CASE WHEN pokemon_score > 0 THEN 1 END) as with_score,
                COUNT(CASE WHEN pokemon_score = 0 OR pokemon_score IS NULL THEN 1 END) as without_score
            FROM fact_pokemon
        """)
        
        pokemon_stats = cursor.fetchone()
        print(f"\nPokémon:")
        print(f"Total: {pokemon_stats[0]}")
        print(f"Avec score: {pokemon_stats[1]}")
        print(f"Sans score: {pokemon_stats[2]}")
        
        # Vérifier les Dresseurs
        cursor.execute("""
            SELECT 
                COUNT(*) as total,
                COUNT(CASE WHEN trainer_score > 0 THEN 1 END) as with_score,
                COUNT(CASE WHEN trainer_score = 0 OR trainer_score IS NULL THEN 1 END) as without_score
            FROM dim_trainer
        """)
        
        trainer_stats = cursor.fetchone()
        print(f"\nDresseurs:")
        print(f"Total: {trainer_stats[0]}")
        print(f"Avec score: {trainer_stats[1]}")
        print(f"Sans score: {trainer_stats[2]}")
        
        # Top 5 Pokémon
        cursor.execute("""
            SELECT pokename, pokemon_score
            FROM fact_pokemon
            WHERE pokemon_score IS NOT NULL
            ORDER BY pokemon_score DESC
            LIMIT 5
        """)
        
        top_pokemon = cursor.fetchall()
        if top_pokemon:
            print("\nTop 5 Pokémon:")
            for i, (name, score) in enumerate(top_pokemon, 1):
                print(f"{i}. {name}: {score:.2f}")
        
        # Top 5 Dresseurs
        cursor.execute("""
            SELECT trainer_name, trainer_score
            FROM dim_trainer
            WHERE trainer_score IS NOT NULL AND trainer_score > 0
            ORDER BY trainer_score DESC
            LIMIT 5
        """)
        
        top_trainers = cursor.fetchall()
        if top_trainers:
            print("\nTop 5 Dresseurs:")
            for i, (name, score) in enumerate(top_trainers, 1):
                print(f"{i}. {name}: {score:.2f}")
    
    def close(self):
        """Ferme la connexion"""
        if self.conn:
            self.conn.close()
            print("\nConnexion fermée")
    
    def run_load(self):
        """Exécute le chargement complet"""
        print("=" * 50)
        print("DÉBUT DU CHARGEMENT (LOAD)")
        print("=" * 50)
        
        if not self.connect():
            return False
        
        try:
            # 1. Charger les données transformées
            data = self.load_latest_transformed_data()
            
            if not data:
                print("Aucune donnée transformée trouvée!")
                print("Lancez d'abord: python etl/transform.py")
                return False
            
            # 2. Vérifier/ajouter les colonnes nécessaires
            self.add_missing_columns_if_needed()
            
            # 3. Sauvegarder les scores actuels
            self.backup_current_scores()
            
            # 4. Mettre à jour les scores Pokémon
            success = True
            if 'pokemon' in data:
                success = success and self.update_pokemon_scores(data['pokemon'])
            else:
                print("Pas de données Pokémon à charger")
            
            # 5. Mettre à jour les scores Dresseurs
            if 'trainers' in data:
                success = success and self.update_trainer_scores(data['trainers'])
            else:
                print("Pas de données Dresseurs à charger")
            
            # 6. Valider ou annuler la transaction
            if success:
                self.conn.commit()
                print("\nTransaction validée!")
                
                # 7. Vérifier le chargement
                self.verify_load()
                
                print("\n" + "=" * 50)
                print("CHARGEMENT TERMINÉ AVEC SUCCÈS!")
                print("=" * 50)
                
                # Informations sur les sauvegardes
                print(f"\nBackups disponibles dans: {self.backup_dir}")
                print("(En cas de problème, les scores originaux sont sauvegardés)")
                
                return True
            else:
                self.conn.rollback()
                print("\nTransaction annulée suite aux erreurs")
                return False
                
        except Exception as e:
            print(f"\nErreur lors du chargement: {e}")
            if self.conn:
                self.conn.rollback()
            import traceback
            traceback.print_exc()
            return False
        finally:
            self.close()


# Point d'entrée principal
if __name__ == "__main__":
    loader = DataLoader()
    success = loader.run_load()
    
    if success:
        print("\n🎯 ETL COMPLET!")
        print("Les données sont maintenant prêtes pour le Machine Learning")
        print("\nProchaines étapes possibles:")
        print("Explorer les données: jupyter notebook")
        print("Préparer pour le ML: python ml/preprocessing.py")
        print("Entraîner les modèles: python ml/train.py")