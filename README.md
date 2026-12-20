# InduTechData — Pipeline de gestion de tickets clients (Redpanda + PySpark)

Projet 9 OpenClassrooms — Exercice 2 : "Gérez des tickets clients avec Redpanda et PySpark"

## Contexte

InduTechData, entreprise industrielle de taille moyenne spécialisée dans
l'analyse de données, vient de migrer vers AWS. Son manager souhaite un POC
(Proof of Concept) sur un système de gestion de tickets clients : les tickets
sont générés en temps réel et doivent être ingérés, traités et analysés au fil
de l'eau, en simulant l'usage de Redpanda (plateforme de streaming compatible
Kafka).

## Objectifs

- Mettre en place un pipeline de streaming avec Redpanda, pour ingérer des
  tickets clients en temps réel.
- Traiter et enrichir ce flux avec PySpark, pour en extraire des statistiques.
- Exporter les résultats dans un format exploitable pour une visualisation
  ultérieure, au sein d'un pipeline entièrement conteneurisé avec Docker.

## Architecture du pipeline

```mermaid
flowchart LR
    P[Producteur Python] -->|tickets JSON| RP[(Redpanda<br/>topic: client_tickets)]
    RP --> C[Consumer PySpark]
    C -->|append, ligne à ligne| T[(Parquet<br/>tickets_enrichis)]
    C -->|append, fenêtre 30s| S[(Parquet<br/>tickets_stats)]
    RP -.->|supervision| CO[Redpanda Console]
```

- **Producteur** : génère un ticket client factice toutes les secondes, et
  l'envoie dans le topic Redpanda `client_tickets`.
- **Redpanda** : Stocke les tickets clients dans un cluster Kafka-compatible pour une gestion en temps réel.
- **Consumer PySpark** : lit le topic en continu,
  enrichit chaque ticket avec une équipe de support assignée,
  et calcule le nombre de tickets par type de demande et priorité toutes les 30 secondes.
- **Sorties** : deux exports Parquet distincts — le détail des tickets
  enrichis, et les statistiques agrégées.

## Structure du projet

```
redpanda-pyspark-project/
├── docker-compose.yml       # orchestration des 3 services
├── producer/
│   ├── producer.py
│   ├── requirements.txt
│   └── Dockerfile
└── consumer/
    ├── streaming_job.py
    ├── requirements.txt
    └── Dockerfile
```

## Prérequis

- Docker & Docker Compose

## Lancer le projet

```bash
docker compose up --build
```

Le pipeline démarre entièrement seul : Redpanda, le producteur et le consumer
s'enchaînent automatiquement, sans intervention
manuelle. Les résultats sont accessibles sur la machine hôte dans `output/`.

Pour arrêter, `Ctrl+C` ou :

```bash
docker compose stop
```

## Consulter les résultats

Le dossier `output/` contient deux jeux de données Parquet :
- `tickets_enrichis/` : chaque ticket, avec sa colonne `support_team`
- `tickets_stats/` : nombre de tickets par type de demande et priorité, par
  fenêtre de 30 secondes


## Démonstration

Vidéo de démonstration : [Voir la vidéo](https://www.youtube.com/watch?v=1GxuaUPmlBs)
