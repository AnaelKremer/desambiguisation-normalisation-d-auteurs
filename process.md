# Pipeline d'agrégation des auteurs

Ce pipeline permet de :

1.  nettoyer les données issues d'un export CSV
2.  normaliser les noms d'auteurs
3.  regrouper plusieurs lignes correspondant au même auteur
4.  produire une forme préférentielle du nom

Le processus repose sur plusieurs passes d'agrégation successives.

------------------------------------------------------------------------

# 1. Lecture du CSV

``` ini
append = pack
label = csv

[use]
plugin = basics
plugin = analytics

[CSVParse]

[CSVObject]
```

### CSVParse

Interprète le fichier CSV et transforme chaque ligne en tableau.

### CSVObject

Convertit chaque ligne CSV en objet JSON avec les noms de colonnes comme clés.  
Cela permet, dans Lodex, d'avoir une ligne d'entête contenant le nom des champs.

Exemple :

``` json
{
  "Nom": "Von Neumann",
  "Prénom": "John",
}
```

------------------------------------------------------------------------

# 2. Création de fonctions utilitaires

Le bloc `[env]` sert ici à faire de la factorisation de code : 

- On identifie un morceau de logique qui nécéssite d'être répété dans plusieurs étapes du loader.
- On extrait cette logique dans une fonction.
- On la réutilise plusieurs fois.

Cette approche présente plusieurs avantages :

- **Réduction de la duplication** : un même bloc de transformation n’est pas recopié à plusieurs endroits dans le pipeline.
- **Maintenance simplifiée** : si la logique doit évoluer, la modification est effectuée une seule fois dans la fonction utilitaire.
- **Lisibilité améliorée** : le pipeline devient plus court et plus facile à comprendre, les opérations complexes étant encapsulées dans des fonctions clairement nommées.

### A. Fusion des objets agrégés

Cette fonction permet de fusionner les objets produits par une étape d’agrégation en regroupant les valeurs par clé.

``` ini
[env]
path = mergeAggregatedObjects
value = fix((data) => \
  _.chain(_.head(data.value) || {}) \
    .mapValues((v, k) => \
      _.chain(data.value) \
        .flatMap(k) \
        .without(null, undefined, "") \
        .value() \
    ) \
    .value() \
)
```

Objectif :

Après une opération `[aggregate]`, les objets sont regroupés dans un tableau `value` sous la forme :

``` json
{
  "id": "0001",
  "value": [
    {
      "Nom": "Von Neumann",
      "Prénom": "John",
      "Année": "1945",
      "Affiliation": ["Institute for Advanced Study"]
    },
    {
      "Nom": "Von Neumann",
      "Prénom": "John",
      "Année": "1946",
      "Affiliation": ["Institute for Advanced Study"]
    },
    {
      "Nom": "Von Neumann",
      "Prénom": "John",
      "Année": "1947",
      "Affiliation": [""]
    }
  ]
}
```

Cette fonction permet de :

-   fusionner les objets contenus dans `value`
-   regrouper les valeurs par clé
-   supprimer les valeurs vides

Dans notre exemple, ele retourne  

```json
{
  "Nom": ["Von Neumann", "Von Neumann", "Von Neumann"],
  "Prénom": ["John", "John", "John"],
  "Année": ["1945", "1946", "1947"],
  "Affiliation": [
    "Institute for Advanced Study",
    "Institute for Advanced Study"
  ]
}
```

### B. Sélection du nom d’auteur dominant

Cette fonction analyse les différentes variantes du nom d’auteur et sélectionne la forme la plus représentative.  

Dans certains jeux de données, un même auteur peut apparaître sous plusieurs formes légèrement différentes. Ces variations peuvent être liées à :  

- l’utilisation d’initiales au lieu du prénom complet ;
- des différences de ponctuation ;
- des variations mineures dans la normalisation du texte.

La fonction `selectDominantAuthorName` intervient **après une étape d’agrégation** qui regroupe plusieurs occurrences d’un même auteur. Elle permet ensuite d’identifier la forme dominante du nom en s’appuyant sur la fréquence des variantes observées.  

```ini
path = selectDominantAuthorName
value = fix((values) => \
  _.chain(values) \
    .countBy() \
    .thru(counts => _.pickBy(counts, n => n >= _.max(_.values(counts)) * 0.7)) \
    .keys() \
    .thru(candidates => candidates.length <= 1 ? candidates : [_.maxBy(candidates, v => v.length)]) \
    .toString() \
    .value() \
)
```

- `.countBy()` Les variantes sont comptées. On obtient un objet associant chaque forme du nom au nombre de fois où elle apparaît :

```json
{
  "von neumann, john": 3,
  "von neumann, j": 1
}
```

- `.thru(counts => _.pickBy(counts, n => n >= _.max(_.values(counts)) * 0.7))` On ne conserve que les variantes dont la fréquence est au moins égale à 70 % de la fréquence maximale observée. Cette étape permet d’écarter les formes marginales tout en conservant plusieurs variantes proches si nécessaire.

- `.keys()` On récupère la ou les variantes obtenues : 

```json
[
  "von neumann, john"
]
```

- `.thru(candidates => candidates.length <= 1 ? candidates : [_.maxBy(candidates, v => v.length)])` On traite ici le cas où plusieurs variantes restent en concurrence. Cela se produit fréquemment, après `.countBy()` on obtient par exemple :

```json
{
  "von neumann, john": 2,
  "von neumann, j": 2
}
```

La fonction conserve d'abord la variante si elle unique. Dans cet exemple, les deux variantes apparaissent avec la même fréquence (0.5). Le filtrage par fréquence (0.7) ne permet donc pas de choisir automatiquement une seule forme.  

Pour résoudre cette ambiguïté, on applique une règle simple : si plusieurs variantes restent en concurrence, la forme la plus longue est retenue, car elle correspond généralement à la forme la plus complète du nom (prénom développé plutôt que simple initiale) : 

```json
[
  "von neumann, john"
]
```

------------------------------------------------------------------------

# 3. Regroupement des colonnes répétées

Certaines colonnes peuvent apparaître sous plusieurs formes :

-   Affiliation
-   Affiliation(2)
-   Affiliation(3)

et

-   Ind Structure
-   Ind Structure(2)
-   Ind Structure(3)

Le bloc suivant les fusionne.

``` ini
[exchange]
value = self().thru(data =>   _.assign({},     _.omitBy(data, (v, k) => /^(Affiliation|Ind Structure)\(\d+\)$/.test(k)),     {       Affiliation: _.chain(data)         .pickBy((v, k) => /^Affiliation(\(\d+\))?$/.test(k))         .values()         .flatten()         .without(null, undefined, "")         .uniq()         .value(),       "Ind Structure": _.chain(data)         .pickBy((v, k) => /^Ind Structure(\(\d+\))?$/.test(k))         .values()         .flatten()         .without(null, undefined, "")         .uniq()         .value()     }   ) )
```

Résultat :

Entrée :

``` json
{
  "Affiliation": ["CNRS"],
  "Affiliation(2)": ["Université de Bordeaux"]
}
```

Sortie :

``` json
{
  "Affiliation": ["CNRS", "Université de Bordeaux"]
}
```

------------------------------------------------------------------------

# 4. Construction du champ nomPrenom

``` ini
[assign]
path = nomPrenom
value = fix(self.Nom, self.Prénom)   .map(str => _.lowerCase(_.trim(str)))   .thru(arr => arr[0] && arr[0].length === 1 ? _.reverse(_.clone(arr)) : arr)   .join(", ")
```

Objectif : produire une forme normalisée :

    nom, prenom

Exemple :

    Enjalbert, Thomas

------------------------------------------------------------------------

# 8. Création d'un identifiant d'agrégation

``` ini
path = idToAggregate
value = get("ID Auteur").thru(id => id === "0" ? _.now().toString(36) + Math.random().toString(36).substr(2) : id)
```

Si `ID Auteur = 0`, un identifiant temporaire est généré pour éviter les
collisions.

------------------------------------------------------------------------

# 9. Première agrégation

``` ini
[replace]
path = id
value = get("idToAggregate")

path = value
value = self()

[aggregate]
path = id
```

Les lignes ayant le même identifiant sont regroupées.

------------------------------------------------------------------------

# 9. Fusion des objets agrégés

``` ini
[exchange]
value = self().thru(env("mergeAggregatedObjects"))
```

Cette étape fusionne les objets regroupés en un seul objet auteur.

------------------------------------------------------------------------

# 10. Création de la clé nomPrenomToAggregate

``` ini
[assign]
path = nomPrenomToAggregate
value = get("nomPrenom").countBy().thru(counts => _.pickBy(counts, n => n >= _.max(_.values(counts)) * 0.7)).keys()   .thru(values => values.length <= 1 ? values : [_.maxBy(values, v => v.length)])   .toString()   .deburr()   .replace(/\./gmi, " ")   .trim()   .toLower()
```

Cette étape permet d'identifier la forme dominante du nom.

------------------------------------------------------------------------

# 11. Deuxième agrégation

``` ini
[replace]
path = id
value = get("nomPrenomToAggregate")

path = value
value = self()

[aggregate]
path = id
```

Les auteurs ayant la même forme dominante du nom sont regroupés.

------------------------------------------------------------------------

# 12. Fusion finale des objets

``` ini
[exchange]
value = self().thru(env("mergeAggregatedObjects"))
```

Les objets agrégés sont fusionnés une nouvelle fois.

------------------------------------------------------------------------

# 13. Détermination du nom préférentiel

``` ini
[assign]
path = nomPrenomPreferentiel
value = get("nomPrenom").countBy().thru(counts => _.pickBy(counts, n => n >= _.max(_.values(counts)) * 0.7)).keys()   .thru(values => values.length <= 1 ? values : [_.maxBy(values, v => v.length)])   .toString()   .deburr()   .toLower()
```

Cette étape détermine la forme finale du nom qui sera utilisée.

------------------------------------------------------------------------

# Résumé

Le pipeline réalise :

1.  nettoyage des colonnes répétées
2.  normalisation des noms
3.  agrégation par identifiant auteur
4.  fusion des objets
5.  agrégation par forme dominante du nom
6.  détermination d'un nom préférentiel