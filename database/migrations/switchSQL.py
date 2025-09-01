import sqlite3
import psycopg2
from psycopg2.extras import execute_batch
import pandas as pd
from pathlib import Path
import os
from dotenv import load_dotenv

load_dotenv()

# Configuration
SQLITE_PATH = "data/raw/database.sqlite"
POSTGRES_CONFIG = {
    "host" : os.getenv("DB_HOST", "localhost"),
    "port": os.getenv("DB_PORT", "5432"),
    "database" : os.getenv("DB_NAME", "pokemon_db"),
    "user": os.getenv("DB_USER", "postgres"),
    "password" : os.getenv("DB_PASSWORD", "postgres"),
}

class SQLiteToPostgresMigration:
    def __init__(self, sqlite_path, postgres_config):
        self.sqlite_path = sqlite_path
        self.postgres_config = postgres_config
        self.sqlite_conn = None
        self.pg_conn = None

    def connect_databases(self):
        print("Connexion à SQLite...")
        if not Path(self.sqlite_path).exists():
            raise FileNotFoundError(f"Fichier SQLite non trouvé: {self.sqlite_path}")
        self.sqlite_conn = sqlite3.connect(self.sqlite_path)

        print("Connexion à PostgreSQL...")
        self.pg_conn = psycopg2.connect(**self.postgres_config)
        self.pg_conn.autocommit = False
    def explore_sqlite_structure(self):
        print("Exploration de SQLite...")

        cursor = self.sqlite_conn.cursor()

        # Lister toutes les tables
        cursor.execute("SELECT name FROM sqlite_master WHERE type='table';")
        tables = cursor.fetchall()

        print("Tables trouvés: ")
        table_info = {}
        for table in tables:
            table_name = table[0]
            print(f"{table_name}")

            # Afficher les colonnes de chaque table
            cursor.execute(f"PRAGMA table_info({table_name})")
            columns = cursor.fetchall()
            table_info[table_name] = columns
            for col in columns:
                print(f"{col[1]} ({col[2]})")

            # Compter les lignes
            cursor.execute(f"SELECT COUNT(*) FROM {table_name}")
            count = cursor.fetchone()[0]
            print(f"->{count} lignes")
        
        return tables, table_info

    def create_postgresql_schema(self):
        print("Création du schéma en étoile dans PostgreSQL...")

        cursor = self.pg_conn.cursor()

         # Script de création des tables
        create_tables_sql = """
        -- Suppression des tables si elles existent
        DROP TABLE IF EXISTS pokemon_trainers CASCADE;
        DROP TABLE IF EXISTS pokemon_types CASCADE;
        DROP TABLE IF EXISTS fact_pokemon CASCADE;
        DROP TABLE IF EXISTS dim_type CASCADE;
        DROP TABLE IF EXISTS dim_trainer CASCADE;
        
        -- Table de dimension: Types
        CREATE TABLE dim_type (
            type_id SERIAL PRIMARY KEY,
            type_name VARCHAR(255) UNIQUE NOT NULL
        );
        
        -- Table de dimension: Dresseurs 
        CREATE TABLE dim_trainer (
            trainer_id VARCHAR(50) PRIMARY KEY,
            trainer_name VARCHAR(255) NOT NULL,
            region VARCHAR(255),
            trainer_score DECIMAL(15,2) DEFAULT 0
        );
        
        -- Table de fait: Pokémon
        CREATE TABLE fact_pokemon (
            pokemon_id INT PRIMARY KEY,
            pokename VARCHAR(255) NOT NULL,
            level INT,
            hp INT,
            atk INT,
            def INT,
            atk_spe INT,
            def_spe INT,
            spd INT,
            base_stat_total INT,
            pokemon_score DECIMAL(15,2) DEFAULT 0
        );
        
        -- Table de liaison: Pokémon-Types
        CREATE TABLE pokemon_types (
            pokemon_id INT REFERENCES fact_pokemon(pokemon_id) ON DELETE CASCADE,
            type_id INT REFERENCES dim_type(type_id) ON DELETE CASCADE,
            PRIMARY KEY (pokemon_id, type_id)
        );
        
        -- Table de liaison: Pokémon-Dresseurs
        CREATE TABLE pokemon_trainers (
            pokemon_id INT REFERENCES fact_pokemon(pokemon_id) ON DELETE CASCADE,
            trainer_id VARCHAR(50) REFERENCES dim_trainer(trainer_id) ON DELETE CASCADE,
            PRIMARY KEY (pokemon_id, trainer_id)
        );
        
        -- Index pour améliorer les performances
        CREATE INDEX idx_pokename ON fact_pokemon(pokename);
        CREATE INDEX idx_pokemon_score ON fact_pokemon(pokemon_score);
        CREATE INDEX idx_trainer_name ON dim_trainer(trainer_name);
        CREATE INDEX idx_trainer_score ON dim_trainer(trainer_score);
        CREATE INDEX idx_type_name ON dim_type(type_name);
        """

        cursor.execute(create_tables_sql)
        self.pg_conn.commit()
        print("Schéma en étoile créé avec succès !")
    
    def extract_and_load_data(self):
        """Extrait les données de SQLite et les charge dans PostgreSQL"""
        print("\nExtraction et chargement des données...")
        
        cursor_sqlite = self.sqlite_conn.cursor()
        cursor_pg = self.pg_conn.cursor()
        
        try:
            # Charger tous les types uniques
            print("\nChargement des types...")
            types_set = set()
            
            # Chercher les colonnes de type dans différentes tables possibles
            cursor_sqlite.execute("SELECT name FROM sqlite_master WHERE type='table';")
            tables = [t[0] for t in cursor_sqlite.fetchall()]
            
            # Essayer de trouver les types dans les données
            for table in tables:
                cursor_sqlite.execute(f"PRAGMA table_info({table})")
                columns = [col[1].lower() for col in cursor_sqlite.fetchall()]
                
                if 'type1' in columns or 'type_1' in columns or 'type' in columns:
                    # Extraire les types de cette table
                    type_columns = [c for c in columns if 'type' in c]
                    for type_col in type_columns:
                        cursor_sqlite.execute(f"SELECT DISTINCT {type_col} FROM {table} WHERE {type_col} IS NOT NULL")
                        types_from_col = cursor_sqlite.fetchall()
                        types_set.update([t[0] for t in types_from_col if t[0]])
            
            # Si aucun type trouvé, créer des types par défaut
            if not types_set:
                types_set = {'Normal', 'Fire', 'Water', 'Electric', 'Grass', 'Ice', 
                            'Fighting', 'Poison', 'Ground', 'Flying', 'Psychic', 
                            'Bug', 'Rock', 'Ghost', 'Dragon', 'Dark', 'Steel', 'Fairy'}
            
            # Insérer les types
            for type_name in types_set:
                cursor_pg.execute(
                    "INSERT INTO dim_type (type_name) VALUES (%s) ON CONFLICT (type_name) DO NOTHING",
                    (type_name,)
                )
            print(f"{len(types_set)} types chargés")
            
            # Charger les Pokémon
            print("\nChargement des Pokémon...")
            
            # Trouver la table des Pokémon
            pokemon_table = None
            for table in tables:
                if 'pokemon' in table.lower() or 'pokedex' in table.lower():
                    pokemon_table = table
                    break
            
            if not pokemon_table and tables:
                pokemon_table = tables[0]  # Prendre la première table par défaut
            
            if pokemon_table:
                # Récupérer les colonnes
                cursor_sqlite.execute(f"PRAGMA table_info({pokemon_table})")
                columns_info = cursor_sqlite.fetchall()
                column_names = [col[1] for col in columns_info]
                
                # Mapper les colonnes
                column_mapping = {
                    'id': ['id', 'pokemon_id', 'pokedex_number', 'number', 'num'],
                    'name': ['name', 'pokename', 'pokemon', 'nom'],
                    'hp': ['hp', 'health', 'vie'],
                    'attack': ['attack', 'atk', 'attaque'],
                    'defense': ['defense', 'def', 'defence'],
                    'sp_attack': ['sp_attack', 'special_attack', 'spa', 'atk_spe', 'special-attack'],
                    'sp_defense': ['sp_defense', 'special_defense', 'spd', 'def_spe', 'special-defense'],
                    'speed': ['speed', 'vitesse', 'spd'],
                    'type1': ['type1', 'type_1', 'primary_type', 'type'],
                    'type2': ['type2', 'type_2', 'secondary_type']
                }
                
                # Trouver les vraies colonnes
                found_columns = {}
                for key, possible_names in column_mapping.items():
                    for col in column_names:
                        if col.lower() in possible_names:
                            found_columns[key] = col
                            break
                
                # Extraire les données
                cursor_sqlite.execute(f"SELECT * FROM {pokemon_table}")
                pokemon_data = cursor_sqlite.fetchall()
                
                # Obtenir l'index de chaque colonne
                col_indices = {col[1]: idx for idx, col in enumerate(columns_info)}
                
                pokemon_count = 0
                for row in pokemon_data:
                    # Extraire les valeurs
                    pokemon_id = row[col_indices.get(found_columns.get('id', 'id'), 0)]
                    name = row[col_indices.get(found_columns.get('name', 'name'), 1)]
                    
                    # Stats
                    hp = row[col_indices.get(found_columns.get('hp', 'hp'), 2)] if 'hp' in found_columns else 50
                    attack = row[col_indices.get(found_columns.get('attack', 'attack'), 3)] if 'attack' in found_columns else 50
                    defense = row[col_indices.get(found_columns.get('defense', 'defense'), 4)] if 'defense' in found_columns else 50
                    sp_attack = row[col_indices.get(found_columns.get('sp_attack', 'sp_attack'), 5)] if 'sp_attack' in found_columns else 50
                    sp_defense = row[col_indices.get(found_columns.get('sp_defense', 'sp_defense'), 6)] if 'sp_defense' in found_columns else 50
                    speed = row[col_indices.get(found_columns.get('speed', 'speed'), 7)] if 'speed' in found_columns else 50
                    
                    # Calculer le total
                    base_stat_total = (hp or 0) + (attack or 0) + (defense or 0) + (sp_attack or 0) + (sp_defense or 0) + (speed or 0)
                    
                    # Insérer le Pokémon
                    cursor_pg.execute("""
                        INSERT INTO fact_pokemon 
                        (pokemon_id, pokename, level, hp, atk, def, atk_spe, def_spe, spd, base_stat_total)
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (pokemon_id) DO UPDATE SET
                            pokename = EXCLUDED.pokename,
                            hp = EXCLUDED.hp,
                            atk = EXCLUDED.atk,
                            def = EXCLUDED.def,
                            atk_spe = EXCLUDED.atk_spe,
                            def_spe = EXCLUDED.def_spe,
                            spd = EXCLUDED.spd,
                            base_stat_total = EXCLUDED.base_stat_total
                    """, (
                        pokemon_id, name, 50,  # level par défaut = 50
                        hp or 0, attack or 0, defense or 0,
                        sp_attack or 0, sp_defense or 0, speed or 0,
                        base_stat_total
                    ))
                    
                    # Gérer les types si présents
                    if 'type1' in found_columns:
                        type1_idx = col_indices.get(found_columns['type1'])
                        type1 = row[type1_idx] if type1_idx < len(row) else None
                        
                        if type1:
                            cursor_pg.execute("""
                                INSERT INTO pokemon_types (pokemon_id, type_id)
                                SELECT %s, type_id FROM dim_type WHERE type_name = %s
                                ON CONFLICT DO NOTHING
                            """, (pokemon_id, type1))
                    
                    if 'type2' in found_columns:
                        type2_idx = col_indices.get(found_columns['type2'])
                        type2 = row[type2_idx] if type2_idx < len(row) else None
                        
                        if type2:
                            cursor_pg.execute("""
                                INSERT INTO pokemon_types (pokemon_id, type_id)
                                SELECT %s, type_id FROM dim_type WHERE type_name = %s
                                ON CONFLICT DO NOTHING
                            """, (pokemon_id, type2))
                    
                    pokemon_count += 1
                
                print(f"{pokemon_count} Pokémon chargés")
            
            # Charger les dresseurs
            print("\nRecherche des dresseurs...")
            trainer_table = None
            for table in tables:
                if 'trainer' in table.lower() or 'dresseur' in table.lower():
                    trainer_table = table
                    break
            
            if trainer_table:
                cursor_sqlite.execute(f"SELECT * FROM {trainer_table}")
                trainers = cursor_sqlite.fetchall()
                
                for trainer in trainers:
                    # Adapter selon la structure de ta table
                    cursor_pg.execute(
                        "INSERT INTO dim_trainer (trainer_id, trainer_name, region) VALUES (%s, %s, %s) ON CONFLICT DO NOTHING",
                        (trainer[0], trainer[1] if len(trainer) > 1 else 'Unknown', 
                         trainer[2] if len(trainer) > 2 else 'Unknown')
                    )
                print(f"{len(trainers)} dresseurs chargés")
            else:
                print("Pas de table de dresseurs trouvée")
            
            self.pg_conn.commit()
            print("Données chargées avec succès!")
            
        except Exception as e:
            self.pg_conn.rollback()
            print(f"Erreur lors du chargement: {e}")
            raise
    
    def verify_migration(self):
        """Vérifie que la migration s'est bien passée"""
        print("Vérification de la migration...")
        
        cursor = self.pg_conn.cursor()
        
        # Comptage des enregistrements
        tables = ['fact_pokemon', 'dim_type', 'dim_trainer', 'pokemon_types', 'pokemon_trainers']
        
        for table in tables:
            try:
                cursor.execute(f"SELECT COUNT(*) FROM {table}")
                count = cursor.fetchone()[0]
                print(f"{table}: {count} enregistrements")
            except:
                print(f"{table}: erreur ou 0 enregistrements")
    
    def close_connections(self):
        if self.sqlite_conn:
            self.sqlite_conn.close()
        if self.pg_conn:
            self.pg_conn.close()
        print("Connexions fermées")
    
    def run_migration(self):
        try:
            self.connect_databases()
            self.explore_sqlite_structure()
            self.create_postgresql_schema()
            self.extract_and_load_data()
            self.verify_migration()
            print("Migration terminée avec succès!")
            
        except Exception as e:
            print(f"Erreur lors de la migration: {e}")
            if self.pg_conn:
                self.pg_conn.rollback()
            raise
        finally:
            self.close_connections()


# Script principal
if __name__ == "__main__":
    print("Démarrage de la migration SQLite -> PostgreSQL")
    print("=" * 50)
    
    # Vérifier que le fichier SQLite existe
    if not Path(SQLITE_PATH).exists():
        print(f"Fichier SQLite non trouvé: {SQLITE_PATH}")
        print("Assurez-vous que le fichier existe et que le chemin est correct.")
        exit(1)
    
    migration = SQLiteToPostgresMigration(SQLITE_PATH, POSTGRES_CONFIG)
    migration.run_migration()