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
        self.sqlite_conn = sqlite3.connect(self.sqlite_path)

        print("Connexion à PostgreSQL...")
        self.pg_conn = psycopg2.connect(**self.postgres_config)
        self.pg_conn.autocommit = False
    
    def explore_sqlite(self):
        print("Exploration de SQLite...")

        cursor = self.sqlite_conn.cursor()

        # Lister toutes les tables
        cursor.execute("SELECT name FROM sqlite_master WHERE type='table';")
        tables = cursor.fetchall()

        print("Tables trouvés: ")
        for table in tables:
            print(f" - {table[0]}")

            # Afficher les colonnes de chaque table
            cursor.execute(f"PRAGMA table_info({table[0]})")
            columns = cursor.fetchall()
            for col in columns:
                print(f" - {col[1]} ({col[2]})")
        
        return tables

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
            type_name VARCHAR(50) UNIQUE NOT NULL
        );
        
        -- Table de dimension: Dresseurs
        CREATE TABLE dim_trainer (
            trainer_id SERIAL PRIMARY KEY,
            trainer_name VARCHAR(255) NOT NULL,
            region VARCHAR(100),
            trainer_score DECIMAL(5,2) DEFAULT 0
        );
        
        -- Table de fait: Pokémon
        CREATE TABLE fact_pokemon (
            pokemon_id SERIAL PRIMARY KEY,
            pokemon_name VARCHAR(255) NOT NULL,
            level INTEGER,
            hp INTEGER,
            atk INTEGER,
            def INTEGER,
            atk_spe INTEGER,
            def_spe INTEGER,
            spd INTEGER,
            base_stat_total INTEGER,
            pokemon_score DECIMAL(5,2) DEFAULT 0
        );
        
        -- Table de liaison: Pokémon-Types
        CREATE TABLE pokemon_types (
            pokemon_id INTEGER REFERENCES fact_pokemon(pokemon_id) ON DELETE CASCADE,
            type_id INTEGER REFERENCES dim_type(type_id) ON DELETE CASCADE,
            PRIMARY KEY (pokemon_id, type_id)
        );
        
        -- Table de liaison: Pokémon-Dresseurs
        CREATE TABLE pokemon_trainers (
            pokemon_id INTEGER REFERENCES fact_pokemon(pokemon_id) ON DELETE CASCADE,
            trainer_id INTEGER REFERENCES dim_trainer(trainer_id) ON DELETE CASCADE,
            PRIMARY KEY (pokemon_id, trainer_id)
        );
        
        -- Index pour améliorer les performances
        CREATE INDEX idx_pokemon_name ON fact_pokemon(pokemon_name);
        CREATE INDEX idx_pokemon_score ON fact_pokemon(pokemon_score);
        CREATE INDEX idx_trainer_name ON dim_trainer(trainer_name);
        CREATE INDEX idx_trainer_score ON dim_trainer(trainer_score);
        CREATE INDEX idx_type_name ON dim_type(type_name);
        """

        cursor.execute(create_tables_sql)
        self.pg_conn.commit()
        print("Schéma en étoile créé avec succès !")
    
    def extract_from_sqlite(self):
        print("Extraction des données depuis SQLite...")

        # Utilisation de pandas pour faciliter la manipulation
        pokemon_df = pd.read_sql_query("SELECT * FROM pokemon", self.sqlite_conn)

        # Vérification si d'autres tables existent
        try:
            trainers_df = pd.read_sql_query("SELECT * FROM trainers", self.sqlite_conn)
        except:
            trainers_df = None
            print("Table trainers non trouvée")
        
        try:
            types_df = pd.read_sql_query("SELECT * FROM types", self.sqlite_conn)
        except:
            types_df = None
            print("Table types non trouvée")
        
        print(f"{len(pokemon_df)} Pokémon extraits")
        if trainers_df is not None:
            print(f" {len(trainers_df)} Dresseurs extraits")
        
        return pokemon_df, trainers_df, types_df
    
    def transform_data(self, pokemon_df, trainers_df = None):
        print("Transformation des données...")

        # Extraire les types uniques
        types = set()

        # Si les colonnes type1/type2 existent
        if 'type1' in pokemon_df.columns:
            types.update(pokemon_df['type1'].dropna().unique())
        if 'type2' in pokemon_df.columns:
            types.update(pokemon_df['type2'].dropna().unique())
        
        # Création du DataFrame des types
        types_df = pd.DataFrame({
            'type_name': sorted(list(types))
        })
        
        # Calcul des stats totales si pas déjà présentes
        if 'base_stat_total' not in pokemon_df.columns:
            stat_columns = ['hp', 'atk', 'def', 'atk_spe', 'def_spe', 'spd']
            existing_stats = [col for col in stat_columns if col in pokemon_df.columns]
            if existing_stats:
                pokemon_df['base_stat_total'] = pokemon_df[existing_stats].sum(axis=1)
        
        print(f"{len(types_df)} types uniques identifiés")
        print(f"Données transformées pour le schéma en étoile")
        
        return pokemon_df, trainers_df, types_df
    
    def load_to_postgresql(self, pokemon_df, trainers_df, types_df):
        print("Chargement des données dans PostgreSQL...")
        
        cursor = self.pg_conn.cursor()
        
        try:
            print("Chargement des types...")
            for type_name in types_df['type_name']:
                cursor.execute(
                    "INSERT INTO dim_type (type_name) VALUES (%s) ON CONFLICT (type_name) DO NOTHING",
                    (type_name,)
                )
            
            if trainers_df is not None:
                print("Chargement des dresseurs...")
                for _, trainer in trainers_df.iterrows():
                    cursor.execute(
                        "INSERT INTO dim_trainer (trainer_name, region) VALUES (%s, %s)",
                        (trainer.get('name', 'Unknown'), trainer.get('region', 'Unknown'))
                    )
            
            print("Chargement des Pokémon...")
            for _, pokemon in pokemon_df.iterrows():
                cursor.execute("""
                    INSERT INTO fact_pokemon 
                    (pokemon_name, level, hp, atk, def, atk_spe, def_spe, spd, base_stat_total)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                    RETURNING pokemon_id
                """, (
                    pokemon.get('name', 'Unknown'),
                    pokemon.get('level', 50),
                    pokemon.get('hp', 0),
                    pokemon.get('atk', 0) or pokemon.get('attack', 0),
                    pokemon.get('def', 0) or pokemon.get('defense', 0),
                    pokemon.get('atk_spe', 0) or pokemon.get('sp_attack', 0),
                    pokemon.get('def_spe', 0) or pokemon.get('sp_defense', 0),
                    pokemon.get('spd', 0) or pokemon.get('speed', 0),
                    pokemon.get('base_stat_total', 0)
                ))
                
                pokemon_id = cursor.fetchone()[0]
                
                # Création des relations Pokémon-Types
                if 'type1' in pokemon and pd.notna(pokemon['type1']):
                    cursor.execute("""
                        INSERT INTO pokemon_types (pokemon_id, type_id)
                        SELECT %s, type_id FROM dim_type WHERE type_name = %s
                    """, (pokemon_id, pokemon['type1']))
                
                if 'type2' in pokemon and pd.notna(pokemon['type2']):
                    cursor.execute("""
                        INSERT INTO pokemon_types (pokemon_id, type_id)
                        SELECT %s, type_id FROM dim_type WHERE type_name = %s
                    """, (pokemon_id, pokemon['type2']))
            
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
            cursor.execute(f"SELECT COUNT(*) FROM {table}")
            count = cursor.fetchone()[0]
            print(f"  • {table}: {count} enregistrements")
    
    def close_connections(self):
        if self.sqlite_conn:
            self.sqlite_conn.close()
        if self.pg_conn:
            self.pg_conn.close()
        print("Connexions fermées")
    
    # Exécution de la migration complète
    def run_migration(self):
        try:
            self.connect_databases()
            self.explore_sqlite_structure()
            self.create_postgresql_schema()
            
            pokemon_df, trainers_df, types_df = self.extract_from_sqlite()
            pokemon_df, trainers_df, types_df = self.transform_data(pokemon_df, trainers_df)
            self.load_to_postgresql(pokemon_df, trainers_df, types_df)
            
            self.verify_migration()
            print("Migration terminée avec succès!")
            
        except Exception as e:
            print(f"Erreur lors de la migration: {e}")
            raise
        finally:
            self.close_connections()


# Script principal
if __name__ == "__main__":
    print("Démarrage de la migration SQLite -> PostgreSQL")
    print("=" * 50)
    
    migration = SQLiteToPostgresMigration(SQLITE_PATH, POSTGRES_CONFIG)
    migration.run_migration()