"""
ETL - EXTRACT
Extraction des données depuis PostgreSQL vers des DataFrames pandas
"""

import pandas as pd
import psycopg2
from psycopg2.extras import RealDictCursor
import os
from dotenv import load_dotenv
from pathlib import Path
import json
from datetime import datetime

load_dotenv()

class DataExtractor:
    def __init__(self):
        """Initialise la connexion à PostgreSQL"""
        self.connection_params = {
            'host': os.getenv('DB_HOST', 'localhost'),
            'port': os.getenv('DB_PORT', '5432'),
            'database': os.getenv('DB_NAME', 'pokemon_db'),
            'user': os.getenv('DB_USER', 'postgres'),
            'password': os.getenv('DB_PASSWORD', 'postgres')
        }
        self.conn = None
        self.data_dir = Path('data/extracted')
        self.data_dir.mkdir(parents=True, exist_ok=True)
        
    def connect(self):
        """Établit la connexion à PostgreSQL"""
        try:
            print("Connexion à PostgreSQL...")
            self.conn = psycopg2.connect(**self.connection_params)
            print("Connexion établie!")
            return True
        except Exception as e:
            print(f"Erreur de connexion: {e}")
            return False
    
    def extract_pokemon_complete(self):
        """
        Extrait tous les Pokémon avec leurs types
        Jointure : fact_pokemon + pokemon_types + dim_type
        """
        print("\nExtraction des Pokémon avec leurs types...")
        
        query = """
        SELECT 
            p.pokemon_id,
            p.pokename,
            p.level,
            p.hp,
            p.atk,
            p.def,
            p.atk_spe,
            p.def_spe,
            p.spd,
            p.base_stat_total,
            p.pokemon_score,
            -- Type 1 (principal)
            MAX(CASE WHEN pt.type_id = t1.type_id THEN t1.type_name END) as type1,
            -- Type 2 (secondaire)
            MAX(CASE WHEN pt.type_id = t2.type_id AND t2.type_id != t1.type_id THEN t2.type_name END) as type2
        FROM 
            fact_pokemon p
        LEFT JOIN 
            pokemon_types pt ON p.pokemon_id = pt.pokemon_id
        LEFT JOIN 
            dim_type t1 ON pt.type_id = t1.type_id
        LEFT JOIN 
            dim_type t2 ON pt.type_id = t2.type_id
        GROUP BY 
            p.pokemon_id, p.pokename, p.level, p.hp, p.atk, 
            p.def, p.atk_spe, p.def_spe, p.spd, p.base_stat_total, p.pokemon_score
        ORDER BY 
            p.pokemon_id;
        """
        
        df = pd.read_sql_query(query, self.conn)
        print(f"{len(df)} Pokémon extraits")
        
        # Afficher un aperçu
        print("\nAperçu des données:")
        print(df.head())
        print(f"\nColonnes: {list(df.columns)}")
        print(f"Types uniques: {df['type1'].nunique()} types principaux")
        
        return df
    
    def extract_trainers_complete(self):
        """
        Extrait tous les dresseurs avec leurs équipes
        Jointure : dim_trainer + pokemon_trainers + fact_pokemon
        """
        print("\nExtraction des dresseurs et leurs équipes...")
        
        query = """
        SELECT 
            t.trainer_id,
            t.trainer_name,
            t.region,
            t.trainer_score,
            COUNT(DISTINCT pt.pokemon_id) as team_size,
            STRING_AGG(DISTINCT p.pokename, ', ' ORDER BY p.pokename) as team_pokemon
        FROM 
            dim_trainer t
        LEFT JOIN 
            pokemon_trainers pt ON t.trainer_id = pt.trainer_id
        LEFT JOIN 
            fact_pokemon p ON pt.pokemon_id = p.pokemon_id
        GROUP BY 
            t.trainer_id, t.trainer_name, t.region, t.trainer_score
        ORDER BY 
            t.trainer_id;
        """
        
        df = pd.read_sql_query(query, self.conn)
        print(f"{len(df)} dresseurs extraits")
        
        # Afficher un aperçu
        print("\nAperçu des données:")
        print(df.head())
        
        return df
    
    def extract_team_compositions(self):
        """
        Extrait les compositions détaillées des équipes
        Pour analyse de la diversité des types
        """
        print("\nExtraction des compositions d'équipes détaillées...")
        
        query = """
        WITH pokemon_with_types AS (
            SELECT 
                p.pokemon_id,
                p.pokename,
                p.pokemon_score,
                STRING_AGG(t.type_name, '/' ORDER BY t.type_name) as types
            FROM 
                fact_pokemon p
            LEFT JOIN 
                pokemon_types pt ON p.pokemon_id = pt.pokemon_id
            LEFT JOIN 
                dim_type t ON pt.type_id = t.type_id
            GROUP BY 
                p.pokemon_id, p.pokename, p.pokemon_score
        )
        SELECT 
            dt.trainer_id,
            dt.trainer_name,
            dt.region,
            pwt.pokemon_id,
            pwt.pokename,
            pwt.types,
            pwt.pokemon_score
        FROM 
            dim_trainer dt
        LEFT JOIN 
            pokemon_trainers ptr ON dt.trainer_id = ptr.trainer_id
        LEFT JOIN 
            pokemon_with_types pwt ON ptr.pokemon_id = pwt.pokemon_id
        ORDER BY 
            dt.trainer_id, pwt.pokemon_id;
        """
        
        df = pd.read_sql_query(query, self.conn)
        print(f"{len(df)} relations dresseur-pokémon extraites")
        
        # Calculer des statistiques
        trainers_with_teams = df[df['pokemon_id'].notna()]['trainer_id'].nunique()
        print(f"{trainers_with_teams} dresseurs ont au moins 1 Pokémon")
        
        return df
    
    def extract_type_statistics(self):
        """
        Extrait des statistiques sur les types
        Pour comprendre la distribution et l'équilibrage
        """
        print("\nExtraction des statistiques par type...")
        
        query = """
        SELECT 
            t.type_id,
            t.type_name,
            COUNT(DISTINCT pt.pokemon_id) as pokemon_count,
            AVG(p.base_stat_total) as avg_stat_total,
            AVG(p.pokemon_score) as avg_score,
            MIN(p.pokemon_score) as min_score,
            MAX(p.pokemon_score) as max_score
        FROM 
            dim_type t
        LEFT JOIN 
            pokemon_types pt ON t.type_id = pt.type_id
        LEFT JOIN 
            fact_pokemon p ON pt.pokemon_id = p.pokemon_id
        GROUP BY 
            t.type_id, t.type_name
        ORDER BY 
            pokemon_count DESC;
        """
        
        df = pd.read_sql_query(query, self.conn)
        print(f"Statistiques pour {len(df)} types")
        
        # Afficher le top 5
        print("\nTop 5 types les plus fréquents:")
        print(df[['type_name', 'pokemon_count', 'avg_stat_total']].head())
        
        return df
    
    def extract_raw_tables(self):
        """
        Extrait toutes les tables brutes pour backup
        """
        print("\nExtraction des tables brutes...")
        
        tables = {
            'fact_pokemon': "SELECT * FROM fact_pokemon",
            'dim_type': "SELECT * FROM dim_type",
            'dim_trainer': "SELECT * FROM dim_trainer",
            'pokemon_types': "SELECT * FROM pokemon_types",
            'pokemon_trainers': "SELECT * FROM pokemon_trainers"
        }
        
        raw_data = {}
        for table_name, query in tables.items():
            df = pd.read_sql_query(query, self.conn)
            raw_data[table_name] = df
            print(f"{table_name}: {len(df)} lignes")
        
        return raw_data
    
    def save_extracted_data(self, dataframes_dict):
        """
        Sauvegarde les données extraites en CSV et JSON
        """
        print("\nSauvegarde des données extraites...")
        
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        
        for name, df in dataframes_dict.items():
            # Sauvegarder en CSV
            csv_path = self.data_dir / f"{name}_{timestamp}.csv"
            df.to_csv(csv_path, index=False)
            print(f"{name} sauvegardé → {csv_path}")
            
            # Sauvegarder les métadonnées en JSON
            metadata = {
                'extraction_date': timestamp,
                'table_name': name,
                'row_count': len(df),
                'columns': list(df.columns),
                'dtypes': df.dtypes.astype(str).to_dict()
            }
            
            json_path = self.data_dir / f"{name}_{timestamp}_metadata.json"
            with open(json_path, 'w') as f:
                json.dump(metadata, f, indent=2)
    
    def close(self):
        """Ferme la connexion"""
        if self.conn:
            self.conn.close()
            print("\nConnexion fermée")
    
    def run_extraction(self):
        """
        Exécute l'extraction complète
        """
        print("=" * 50)
        print("DÉBUT DE L'EXTRACTION")
        print("=" * 50)
        
        if not self.connect():
            return None
        
        try:
            # Extraire toutes les données
            pokemon_df = self.extract_pokemon_complete()
            trainers_df = self.extract_trainers_complete()
            teams_df = self.extract_team_compositions()
            types_stats_df = self.extract_type_statistics()
            raw_tables = self.extract_raw_tables()
            
            # Préparer pour la sauvegarde
            all_dataframes = {
                'pokemon_complete': pokemon_df,
                'trainers_complete': trainers_df,
                'team_compositions': teams_df,
                'type_statistics': types_stats_df,
                **raw_tables  # Ajouter les tables brutes
            }
            
            # Sauvegarder
            self.save_extracted_data(all_dataframes)
            
            print("\n" + "=" * 50)
            print("EXTRACTION TERMINÉE AVEC SUCCÈS!")
            print("=" * 50)
            
            # Résumé
            print("\nRÉSUMÉ DE L'EXTRACTION:")
            print(f"Pokémon: {len(pokemon_df)} enregistrements")
            print(f"Dresseurs: {len(trainers_df)} enregistrements")
            print(f"Compositions d'équipe: {len(teams_df)} relations")
            print(f"Types: {len(types_stats_df)} types uniques")
            print(f"\nDonnées sauvegardées dans: {self.data_dir}")
            
            return all_dataframes
            
        except Exception as e:
            print(f"\nErreur lors de l'extraction: {e}")
            raise
        finally:
            self.close()


# Point d'entrée principal
if __name__ == "__main__":
    extractor = DataExtractor()
    extracted_data = extractor.run_extraction()
    
    if extracted_data:
        print("\nProchaine étape: Transform (calcul des scores)")
        print("Lancer: python etl/transform.py")