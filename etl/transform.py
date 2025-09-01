"""
ETL - TRANSFORM
Transformation des données : nettoyage, calcul des scores, gestion des doublons
"""

import pandas as pd
import numpy as np
from pathlib import Path
import json
from datetime import datetime
import warnings
warnings.filterwarnings('ignore')

class DataTransformer:
    def __init__(self):
        """Initialise le transformer avec les chemins et paramètres"""
        self.extracted_dir = Path('data/extracted')
        self.processed_dir = Path('data/processed')
        self.processed_dir.mkdir(parents=True, exist_ok=True)
        
        # Paramètres de scoring
        # Tous les types ont la même valeur (pas de bonus/malus)
        self.type_multipliers = {
            'Dragon': 1.0,
            'Steel': 1.0,
            'Psychic': 1.0,
            'Fire': 1.0,
            'Water': 1.0,
            'Electric': 1.0,
            'Dark': 1.0,
            'Fighting': 1.0,
            'Ghost': 1.0,
            'Fairy': 1.0,
            'Ice': 1.0,
            'Flying': 1.0,
            'Poison': 1.0,
            'Ground': 1.0,
            'Rock': 1.0,
            'Grass': 1.0,
            'Bug': 1.0,
            'Normal': 1.0
        }
        
        self.diversity_multipliers = {
            1: 1.0,    # Mono-type (pas de pénalité)
            2: 1.05,   # Petit bonus
            3: 1.1,    # Bonus modéré
            4: 1.2,    # Bon bonus
            5: 1.35,   # Excellent bonus
            6: 1.5,    # Bonus maximal
            7: 1.6,    # Super diversité (plus de 6 types)
            8: 1.7,    # Ultra diversité
        }
        
    def load_latest_extracted_data(self):
        """Charge les données extraites les plus récentes"""
        print("Chargement des données extraites...")
        
        data = {}
        files_found = {}
        
        # Chercher les fichiers CSV les plus récents
        for csv_file in self.extracted_dir.glob("*.csv"):
            if "_metadata.json" not in str(csv_file):
                # Extraire le nom de base (sans timestamp)
                base_name = '_'.join(csv_file.stem.split('_')[:-2])
                
                if base_name not in files_found or csv_file.stat().st_mtime > files_found[base_name].stat().st_mtime:
                    files_found[base_name] = csv_file
        
        # Charger les fichiers
        for name, file_path in files_found.items():
            data[name] = pd.read_csv(file_path)
            print(f"{name}: {len(data[name])} lignes chargées")
        
        return data
    
    def clean_pokemon_data(self, df):
        """Nettoie les données des Pokémon"""
        print("\nNettoyage des données Pokémon...")
        
        original_count = len(df)
        
        # 1. Supprimer les doublons exacts
        df = df.drop_duplicates()
        duplicates_removed = original_count - len(df)
        
        # 2. Gérer les valeurs manquantes dans les stats
        stat_columns = ['hp', 'atk', 'def', 'atk_spe', 'def_spe', 'spd']
        
        # Remplacer les NaN par 0 dans les stats
        for col in stat_columns:
            if col in df.columns:
                df[col] = df[col].fillna(0).astype(int)
        
        # 3. Gérer les doublons de noms (garder le plus fort)
        if 'pokename' in df.columns:
            # Si plusieurs Pokémon ont le même nom, garder celui avec les meilleures stats
            df = df.sort_values('base_stat_total', ascending=False).drop_duplicates('pokename', keep='first')
        
        # 4. Valider les plages de valeurs
        for col in stat_columns:
            if col in df.columns:
                # Les stats ne peuvent pas être négatives
                df.loc[df[col] < 0, col] = 0
                # Les stats individuelles ne dépassent généralement pas 255
                df.loc[df[col] > 255, col] = 255
        
        # 5. Recalculer base_stat_total
        existing_stats = [col for col in stat_columns if col in df.columns]
        if existing_stats:
            df['base_stat_total'] = df[existing_stats].sum(axis=1)
        
        # 6. Gérer les types manquants
        if 'type1' in df.columns:
            df['type1'] = df['type1'].fillna('Normal')
        
        print(f"Doublons supprimés: {duplicates_removed}")
        print(f"Pokémon après nettoyage: {len(df)}")
        print(f"Valeurs manquantes restantes: {df.isnull().sum().sum()}")
        
        return df
    
    def calculate_pokemon_score(self, row):
        """
        Calcule le score d'un Pokémon (0-100)
        Formule : 60% stats + 20% double-type + 20% équilibre des stats
        """
        # 1. Score basé sur les stats totales (60% du score)
        max_stat_total = 720  # Maximum théorique (6 stats * 120)
        stat_score = (row['base_stat_total'] / max_stat_total) * 60
        
        # 2. Bonus double-type (20% du score)
        # Avoir deux types est un avantage stratégique
        has_type2 = pd.notna(row.get('type2')) and row.get('type2') != ''
        type_bonus = 20 if has_type2 else 10  # 20 points si double-type, 10 si mono-type
        
        # 3. Score d'équilibre des stats (20% du score)
        stats = [row.get('hp', 0), row.get('atk', 0), row.get('def', 0), 
                 row.get('atk_spe', 0), row.get('def_spe', 0), row.get('spd', 0)]
        
        if sum(stats) > 0:
            # Coefficient de variation (moins c'est élevé, plus c'est équilibré)
            cv = np.std(stats) / np.mean(stats) if np.mean(stats) > 0 else 1
            balance_score = (1 - min(cv, 1)) * 20
        else:
            balance_score = 0
        
        # Score final
        final_score = stat_score + type_bonus + balance_score
        
        # Bonus pour les légendaires (si on avait cette info)
        if row.get('base_stat_total', 0) > 600:
            final_score *= 1.1  # +10% pour les pseudo-légendaires
        
        return min(100, max(0, final_score))
    
    def transform_pokemon(self, pokemon_df):
        """Transforme et score les données Pokémon"""
        print("\nCalcul des scores Pokémon...")
        
        # Nettoyer d'abord
        pokemon_df = self.clean_pokemon_data(pokemon_df)
        
        # Calculer les scores
        pokemon_df['pokemon_score_calculated'] = pokemon_df.apply(self.calculate_pokemon_score, axis=1)
        
        # Arrondir à 2 décimales
        pokemon_df['pokemon_score_calculated'] = pokemon_df['pokemon_score_calculated'].round(2)
        
        # Statistiques
        print(f"Score moyen: {pokemon_df['pokemon_score_calculated'].mean():.2f}")
        print(f"Score médian: {pokemon_df['pokemon_score_calculated'].median():.2f}")
        print(f"Score min: {pokemon_df['pokemon_score_calculated'].min():.2f}")
        print(f"Score max: {pokemon_df['pokemon_score_calculated'].max():.2f}")
        
        # Top 5 Pokémon
        print("\nTop 5 Pokémon par score:")
        top5 = pokemon_df.nlargest(5, 'pokemon_score_calculated')[['pokename', 'type1', 'type2', 'base_stat_total', 'pokemon_score_calculated']]
        print(top5.to_string(index=False))
        
        return pokemon_df
    
    def calculate_trainer_score(self, trainer_id, team_df, pokemon_scores):
        """
        Calcule le score d'un dresseur basé sur son équipe
        """
        # Récupérer l'équipe du dresseur
        trainer_team = team_df[team_df['trainer_id'] == trainer_id]
        
        if len(trainer_team) == 0:
            return 0, 0  # Pas d'équipe
        
        # Récupérer les scores des Pokémon
        team_scores = []
        team_types = set()
        
        for _, pokemon in trainer_team.iterrows():
            # Score du Pokémon
            if pd.notna(pokemon.get('pokemon_score')):
                team_scores.append(pokemon['pokemon_score'])
            
            # Types du Pokémon
            if pd.notna(pokemon.get('types')):
                types = pokemon['types'].split('/')
                team_types.update(types)
        
        if not team_scores:
            return 0, 0
        
        # Score de base = moyenne des scores Pokémon
        base_score = np.mean(team_scores)
        
        # Multiplicateur de diversité
        diversity = len(team_types)
        diversity_mult = self.diversity_multipliers.get(min(diversity, 8), 1.0)
        
        # Score final
        final_score = base_score * diversity_mult
        
        return min(100, final_score), diversity
    
    def transform_trainers(self, trainers_df, teams_df, pokemon_df):
        """Transforme et score les données des dresseurs"""
        print("\nCalcul des scores des dresseurs...")
        
        # Merger les scores des Pokémon dans les équipes
        if 'pokemon_id' in teams_df.columns and 'pokemon_id' in pokemon_df.columns:
            teams_df = teams_df.merge(
                pokemon_df[['pokemon_id', 'pokemon_score_calculated']], 
                on='pokemon_id', 
                how='left',
                suffixes=('', '_calc')
            )
            teams_df['pokemon_score'] = teams_df.get('pokemon_score_calculated', 0)
        
        # Calculer le score pour chaque dresseur
        trainer_scores = []
        trainer_diversities = []
        
        for trainer_id in trainers_df['trainer_id'].unique():
            score, diversity = self.calculate_trainer_score(trainer_id, teams_df, pokemon_df)
            trainer_scores.append(score)
            trainer_diversities.append(diversity)
        
        trainers_df['trainer_score_calculated'] = trainer_scores
        trainers_df['type_diversity'] = trainer_diversities
        
        # Arrondir
        trainers_df['trainer_score_calculated'] = trainers_df['trainer_score_calculated'].round(2)
        
        # Nettoyer les dresseurs sans équipe
        trainers_with_teams = trainers_df[trainers_df['trainer_score_calculated'] > 0]
        
        if len(trainers_with_teams) > 0:
            print(f"Dresseurs avec équipe: {len(trainers_with_teams)}/{len(trainers_df)}")
            print(f"Score moyen: {trainers_with_teams['trainer_score_calculated'].mean():.2f}")
            print(f"Diversité moyenne: {trainers_with_teams['type_diversity'].mean():.2f} types")
            
            # Top 5 dresseurs
            print("\nTop 5 Dresseurs par score:")
            top5 = trainers_with_teams.nlargest(5, 'trainer_score_calculated')[['trainer_name', 'region', 'type_diversity', 'trainer_score_calculated']]
            print(top5.to_string(index=False))
        
        return trainers_df, teams_df
    
    def remove_anomalies(self, pokemon_df, trainers_df):
        """Détecte et traite les anomalies"""
        print("\nDétection des anomalies...")
        
        anomalies_count = 0
        
        # Anomalies Pokémon
        # 1. Pokémon avec stats totales impossibles
        impossible_stats = pokemon_df[pokemon_df['base_stat_total'] > 720]
        if len(impossible_stats) > 0:
            print(f"{len(impossible_stats)} Pokémon avec stats > 720 (corrigés)")
            pokemon_df.loc[pokemon_df['base_stat_total'] > 720, 'base_stat_total'] = 720
            anomalies_count += len(impossible_stats)
        
        # 2. Pokémon sans nom
        no_name = pokemon_df[pokemon_df['pokename'].isna()]
        if len(no_name) > 0:
            print(f"{len(no_name)} Pokémon sans nom (supprimés)")
            pokemon_df = pokemon_df[pokemon_df['pokename'].notna()]
            anomalies_count += len(no_name)
        
        # Anomalies Dresseurs
        # 1. Dresseurs avec scores impossibles
        impossible_scores = trainers_df[trainers_df['trainer_score_calculated'] > 100]
        if len(impossible_scores) > 0:
            print(f"{len(impossible_scores)} dresseurs avec score > 100 (corrigés)")
            trainers_df.loc[trainers_df['trainer_score_calculated'] > 100, 'trainer_score_calculated'] = 100
            anomalies_count += len(impossible_scores)
        
        print(f"Total anomalies traitées: {anomalies_count}")
        
        return pokemon_df, trainers_df
    
    def save_transformed_data(self, dataframes_dict):
        """Sauvegarde les données transformées"""
        print("\nSauvegarde des données transformées...")
        
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        
        for name, df in dataframes_dict.items():
            # CSV
            csv_path = self.processed_dir / f"{name}_transformed_{timestamp}.csv"
            df.to_csv(csv_path, index=False)
            print(f"{name} → {csv_path}")
            
            # Métadonnées
            metadata = {
                'transformation_date': timestamp,
                'table_name': name,
                'row_count': len(df),
                'columns': list(df.columns),
                'score_stats': {}
            }
            
            # Ajouter les stats de score si présentes
            if 'pokemon_score_calculated' in df.columns:
                metadata['score_stats']['pokemon'] = {
                    'mean': float(df['pokemon_score_calculated'].mean()),
                    'std': float(df['pokemon_score_calculated'].std()),
                    'min': float(df['pokemon_score_calculated'].min()),
                    'max': float(df['pokemon_score_calculated'].max())
                }
            
            if 'trainer_score_calculated' in df.columns:
                metadata['score_stats']['trainer'] = {
                    'mean': float(df['trainer_score_calculated'].mean()),
                    'std': float(df['trainer_score_calculated'].std()),
                    'min': float(df['trainer_score_calculated'].min()),
                    'max': float(df['trainer_score_calculated'].max())
                }
            
            json_path = self.processed_dir / f"{name}_transformed_{timestamp}_metadata.json"
            with open(json_path, 'w') as f:
                json.dump(metadata, f, indent=2)
    
    def run_transformation(self):
        """Exécute la transformation complète"""
        print("=" * 50)
        print("DÉBUT DE LA TRANSFORMATION")
        print("=" * 50)
        
        try:
            # 1. Charger les données
            data = self.load_latest_extracted_data()
            
            if not data:
                print("Aucune donnée extraite trouvée!")
                print("Lancez d'abord: python etl/extract.py")
                return None
            
            # 2. Transformer les Pokémon
            pokemon_df = None
            if 'pokemon_complete' in data:
                pokemon_df = self.transform_pokemon(data['pokemon_complete'])
            elif 'fact_pokemon' in data:
                pokemon_df = self.transform_pokemon(data['fact_pokemon'])
            
            # 3. Transformer les dresseurs
            trainers_df = None
            teams_df = None
            if 'trainers_complete' in data and 'team_compositions' in data and pokemon_df is not None:
                trainers_df, teams_df = self.transform_trainers(
                    data['trainers_complete'],
                    data['team_compositions'],
                    pokemon_df
                )
            
            # 4. Traiter les anomalies
            if pokemon_df is not None and trainers_df is not None:
                pokemon_df, trainers_df = self.remove_anomalies(pokemon_df, trainers_df)
            
            # 5. Préparer les données pour la sauvegarde
            transformed_data = {}
            if pokemon_df is not None:
                transformed_data['pokemon'] = pokemon_df
            if trainers_df is not None:
                transformed_data['trainers'] = trainers_df
            if teams_df is not None:
                transformed_data['teams'] = teams_df
            
            # 6. Sauvegarder
            if transformed_data:
                self.save_transformed_data(transformed_data)
            
            print("\n" + "=" * 50)
            print("TRANSFORMATION TERMINÉE AVEC SUCCÈS!")
            print("=" * 50)
            
            # Résumé final
            print("\nRÉSUMÉ DE LA TRANSFORMATION:")
            if pokemon_df is not None:
                print(f"Pokémon transformés: {len(pokemon_df)}")
                print(f"Score moyen: {pokemon_df['pokemon_score_calculated'].mean():.2f}/100")
            if trainers_df is not None:
                valid_trainers = trainers_df[trainers_df['trainer_score_calculated'] > 0]
                print(f"Dresseurs avec équipes: {len(valid_trainers)}/{len(trainers_df)}")
                if len(valid_trainers) > 0:
                    print(f"Score moyen: {valid_trainers['trainer_score_calculated'].mean():.2f}/100")
            
            print(f"\nDonnées sauvegardées dans: {self.processed_dir}")
            
            return transformed_data
            
        except Exception as e:
            print(f"\nErreur lors de la transformation: {e}")
            import traceback
            traceback.print_exc()
            return None


# Point d'entrée principal
if __name__ == "__main__":
    transformer = DataTransformer()
    transformed_data = transformer.run_transformation()
    
    if transformed_data:
        print("\nProchaine étape: Load (chargement dans PostgreSQL)")
        print("Lancer: python etl/load.py")