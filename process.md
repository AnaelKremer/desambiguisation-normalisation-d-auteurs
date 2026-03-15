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

Dans notre exemple, elle retourne  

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
["von neumann, john"]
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
["von neumann, john"]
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
value = self().thru(data => \
  _.assign({}, \
    _.omitBy(data, (v, k) => /^(Affiliation|Ind Structure)\(\d+\)$/.test(k)), \
    { \
      Affiliation: _.chain(data) \
        .pickBy((v, k) => /^Affiliation(\(\d+\))?$/.test(k)) \
        .values() \
        .flatten() \
        .without(null, undefined, "") \
        .uniq() \
        .value(), \
      "Ind Structure": _.chain(data) \
        .pickBy((v, k) => /^Ind Structure(\(\d+\))?$/.test(k)) \
        .values() \
        .flatten() \
        .without(null, undefined, "") \
        .uniq() \
        .value() \
    } \
  ) \
)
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

- `value = self().thru(data => ...)` On récupère l’objet courant (`self()`) et on le passe à une fonction de transformation.  

- `_.assign({}, ...)` Reconstruit l’objet final après les transformations suivantes : 

- `_.omitBy(data, (v, k) => /^(Affiliation|Ind Structure)\(\d+\)$/.test(k))` Va supprimer, après les instructions suivantes, les colonnes intermédiaires comme Affiliation(2), Affiliation(3) à partir d'une regex :  

- `_.pickBy((v, k) => /^Affiliation(\(\d+\))?$/.test(k))` Cette instruction sélectionne toutes les clés correspondant au motif :
    - Affiliation
    - Affiliation(2)
    - Affiliation(3)

- `.values()` On récupère ici les valeurs de toutes ces colonnes.  

- `.flatten()` Aplati le tableau en un seul niveau.

- `.without(null, undefined)` Supprime les valeurs vides.  

- `.uniq()` Supprime les doublons.

`.value()` Clotûre la chaîne de traitements débutée par `.chain()`

------------------------------------------------------------------------

# 4. Normalisation du nom et du prénom et correction des inversions

Cette étape construit une forme normalisée du nom d’auteur à partir des champs `Nom` et `Prénom`. Elle réalise également certaines corrections automatiques, notamment la détection de cas où les champs auraient été inversés.  

La forme produite est une chaîne de caractères sous la forme : `nom, prenom`  

``` ini
[assign]
path = nomPrenom
value = fix(self.Nom, self.Prénom) \
  .map(str => _.lowerCase(_.trim(str))) \
  .thru(arr => \
    _.chain(_.words(arr[0] || "")) \
      .thru(words => words.length > 0 && _.every(words, w => w.length === 1)) \
      .thru(onlyInitials => onlyInitials ? _.reverse(_.clone(arr)) : arr) \
      .value() \
  ) \
  .join(", ")
```

- `fix(self.Nom, self.Prénom)` On regroupe les deux champs dans un tableau.

- `.map(str => _.lowerCase(_.trim(str)))` Chaque élément est normalisé :

    - suppression des espaces inutiles.

    - conversion en minuscules.

    - harmonisation des séparateurs.

Exemple :

`"Jean-Baptiste Joseph" → "jean baptiste joseph"`  

**Dans certains cas les données des champs `Nom` et `Prénom` sont inversées. On peut repérer automatiquement ces inversions lorsque le premier champ ressemble non pas à un nom de famille, mais à une initiale ou une suite d’initiales.**

- `.thru(arr => ...)`
On applique ensuite une vérification sur le premier élément du tableau, c’est-à-dire la valeur supposée correspondre au nom.

- `_.words(arr[0] || "")`
Le premier élément est découpé en mots.

Exemples :

"J."       → ["j"]
"J-B J."   → ["j", "b", "j"]
"Jean"    → ["jean"]

- `_.every(words, w => w.length === 1)` On vérifie si tous les mots du premier champ ont une longueur de 1 (auquel cas ce sont des initiales).

- `.thru(onlyInitials => onlyInitials ? _.reverse(_.clone(arr)) : arr)` Si le premier élément est constitué uniquement d’initiales, alors le tableau est inversé.  

Exemple : 

```JSON
[
  {
    "Nom": "von Neumann",
    "Prénom": "John"
  },
  {
    "Nom": "J.",
    "Prénom": "von Neumann"
  },
  {
    "Nom": "Fourier",
    "Prénom": "Jean Baptiste Joseph"
  },
  {
    "Nom": "J-B J.",
    "Prénom": "Fourier"
  }
]
```

Résultat après normalisation et correction des inversions : 

```JSON
[
  {
    "Nom": "von Neumann",
    "Prénom": "John",
    "nomPrenom": "von neumann, john"
  },
  {
    "Nom": "J.",
    "Prénom": "von Neumann",
    "nomPrenom": "von neumann, j"
  },
  {
    "Nom": "Fourier",
    "Prénom": "Jean Baptiste Joseph",
    "nomPrenom": "fourier, jean baptiste joseph"
  },
  {
    "Nom": "J-B J.",
    "Prénom": "Fourier",
    "nomPrenom": "fourier, j b j"
  }
]
```

Cette heuristique permet de corriger automatiquement une partie des inversions les plus fréquentes, sans prétendre résoudre tous les cas. En effet si un prénom développé et un nom développé sont inversés, il n’existe pas de règle fiable permettant de distinguer un prénom d’un nom dans ce cas.

------------------------------------------------------------------------

# 5. Création d'un identifiant d'agrégation

``` ini
path = idToAggregate
value = get("ID Auteur").thru(id => id === "0" ? _.now().toString(36) + Math.random().toString(36).substr(2) : id)
```

Si `ID Auteur = 0`, un identifiant temporaire est généré pour éviter les
collisions.

------------------------------------------------------------------------

# 6. Première agrégation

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

# 7. Fusion des objets agrégés

``` ini
[exchange]
value = self().thru(env("mergeAggregatedObjects"))
```

Cette étape fusionne les objets regroupés en un seul objet auteur.

------------------------------------------------------------------------

# 8. Création de la clé nomPrenomToAggregate

``` ini
[assign]
path = nomPrenomToAggregate
value = get("nomPrenom").countBy().thru(counts => _.pickBy(counts, n => n >= _.max(_.values(counts)) * 0.7)).keys()   .thru(values => values.length <= 1 ? values : [_.maxBy(values, v => v.length)])   .toString()   .deburr()   .replace(/\./gmi, " ")   .trim()   .toLower()
```

Cette étape permet d'identifier la forme dominante du nom.

------------------------------------------------------------------------

# 9. Deuxième agrégation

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

# 10. Fusion finale des objets

``` ini
[exchange]
value = self().thru(env("mergeAggregatedObjects"))
```

Les objets agrégés sont fusionnés une nouvelle fois.

------------------------------------------------------------------------

# 11. Détermination du nom préférentiel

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