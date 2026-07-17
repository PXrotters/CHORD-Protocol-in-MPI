# Protocolul CHORD in MPI

Implementare a protocolului **CHORD** (Distributed Hash Table) intr-un mediu distribuit folosind **MPI** (Message Passing Interface). Proiectul simuleaza un sistem de cautare distribuita cu complexitate **O(log N)**, bazat pe structura de **Finger Table**.

Tema 2 — Algoritmi Paraleli si Distribuiti (APD), Universitatea Politehnica Bucuresti

**Autor:** Lemnaru Mihai-Daniel | **Grupa:** 344C4 | **Ianuarie 2026**

---

## Cuprins

- [Descriere](#descriere)
- [Arhitectura CHORD](#arhitectura-chord)
- [Detalii de implementare](#detalii-de-implementare)
- [Structuri de date](#structuri-de-date)
- [Tehnologii si dependinte](#tehnologii-si-dependinte)
- [Structura proiectului](#structura-proiectului)
- [Compilare si rulare](#compilare-si-rulare)
- [Testare](#testare)
- [Format intrare / iesire](#format-intrare--iesire)

---

## Descriere

Proiectul implementeaza o **versiune statica simplificata** a protocolului CHORD, in care:

- Fiecare **proces MPI** joaca rolul unui **nod** dintr-un inel distribuit
- Topologia inelului si nodurile sunt **cunoscute de la inceput** (nu exista join/leave dinamic)
- Comunicarea se face exclusiv prin **MPI_Send / MPI_Recv**
- Rutarea mesajelor atinge complexitatea **O(log N)** prin utilizarea Finger Table

Sistemul rezolva cereri de tip **lookup**: "gaseste nodul responsabil pentru cheia K", propagand mesajele prin inel pana la nodul corect.

---

## Arhitectura CHORD

Protocolul CHORD organizeaza nodurile pe un **cerc de identificatori** cu `m = 4`, rezultand un spatiu de `2^4 = 16` ID-uri posibile (0..15).

```
         0
      15   1
    14       2
   13         3
   12         4
    11       5
      10   6
         7
        8  9

  Noduri active: {1, 5, 10}
  Inel CHORD cu m=4, RING_SIZE=16
```

### Concepte cheie

| Concept | Descriere |
|---|---|
| **ID Nod** | Identificator unic in intervalul `[0, 15]` |
| **Succesor** | Primul nod in sens crescator pe inel fata de nodul curent |
| **Predecesor** | Nodul care precede in ordinea circulara |
| **Finger Table** | Tabela de scurtaturi cu `m` intrari; `finger[i].start = (id + 2^i) mod 2^m` |
| **Lookup** | Cautare distribuita: gaseste nodul responsabil pentru o cheie data |

### Exemplu Finger Table

Pentru un nod cu `ID = 1` si noduri active `{1, 5, 10}`:

| Finger | Formula | Start | Nod responsabil |
|--------|---------|-------|-----------------|
| `finger[0]` | `(1 + 2^0) mod 16` | 2 | 5 |
| `finger[1]` | `(1 + 2^1) mod 16` | 3 | 5 |
| `finger[2]` | `(1 + 2^2) mod 16` | 5 | 5 |
| `finger[3]` | `(1 + 2^3) mod 16` | 9 | 10 |

---

## Detalii de implementare

Implementarea este structurata in **5 componente** principale:

### 1. Construirea Finger Table — `build_finger_table()`

Construieste tabela de scurtaturi pentru rutarea logaritmica:

- Se itereaza prin puterile lui 2: `2^0, 2^1, ..., 2^(M-1)`
- Se calculeaza pozitia de start: `start = (self.id + 2^i) mod RING_SIZE`
- Se identifica nodul responsabil folosind `find_successor_simple()` — cauta primul nod cu ID >= start in lista sortata

### 2. Cautarea celui mai bun finger — `closest_preceding_finger()`

Gaseste cel mai bun nod intermediar catre care sa fie trimis mesajul:

- **Parcurgere inversa** a tabelei (de la `M-1` la `0`) pentru a prioritiza cel mai mare salt
- **Verificare interval**: nodul din finger table trebuie sa fie strict in intervalul deschis `(self.id, key)`
- **Fallback**: daca niciun finger nu este valid, se returneaza succesorul direct

### 3. Procesarea cererilor — `handle_lookup_request()`

Functia principala de decizie la primirea unei cereri de lookup:

1. Adauga `self.id` in traseul mesajului (`path[]`)
2. Verifica daca cheia se afla in intervalul `(self.id, self.successor]`
   - **DA** — succesorul este destinatia finala, trimite `TAG_LOOKUP_REP` catre initiator
   - **NU** — gaseste urmatorul nod via `closest_preceding_finger()`, trimite `TAG_LOOKUP_REQ` mai departe

### 4. Initierea lookup-urilor locale

Pentru fiecare cheie citita din fisierul de intrare:
- Se creeaza un `LookupMsg` cu `initiator_id`, `key` si `path_len = 0`
- Se trimite catre propriul rank MPI cu tag-ul `TAG_LOOKUP_REQ`

### 5. Bucla de procesare (Service Loop)

Asigura functionarea distribuita a intregului sistem:

```
while (nodes_done_count < world_size):
    recv(message)
    |
    |-- TAG_LOOKUP_REQ --> handle_lookup_request()
    |-- TAG_LOOKUP_REP --> afisare traseu + contor
    |-- TAG_DONE       --> incrementare nodes_done_count

    Cand toate lookup-urile proprii sunt gata --> trimite TAG_DONE catre toti
    Se opreste cand a primit DONE de la TOATE procesele
```

### Observatii

- Functia `is_between()` gestioneaza intervalul deschis `(start, end)` pe inelul circular, inclusiv cazul de wrap-around peste capatul inelului
- Terminarea distribuita: un nod trimite `TAG_DONE` doar dupa ce si-a terminat propriile lookup-uri, dar continua sa ruteze mesajele altor noduri
- Daca un nod nu are lookup-uri, trimite `TAG_DONE` imediat

---

## Structuri de date

```c
// Intrare in Finger Table
typedef struct {
    int start;    // start[i] = (id + 2^i) mod 2^m
    int node;     // finger[i] = succesor(start)
} Finger;

// Starea locala a unui nod CHORD
typedef struct {
    int id;              // ID CHORD al nodului
    int successor;       // succesorul in inel
    int predecessor;     // predecesorul in inel
    Finger finger[M];   // finger table (M = 4 intrari)
} NodeState;

// Mesaj de lookup transmis intre noduri
typedef struct {
    int initiator_id;     // cine a initiat lookup-ul
    int current_id;       // nodul care proceseaza mesajul
    int key;              // cheia cautata
    int path[MAX_PATH];   // traseul lookup-ului
    int path_len;         // lungimea traseului
} LookupMsg;
```

### Tag-uri MPI

| Tag | Scop |
|-----|------|
| `TAG_LOOKUP_REQ` | Cerere de lookup transmisa catre urmatorul nod |
| `TAG_LOOKUP_REP` | Raspuns cu traseul complet, trimis inapoi la initiator |
| `TAG_DONE` | Semnal de terminare distribuita |

---

## Tehnologii si dependinte

| Tehnologie | Versiune / Detalii |
|---|---|
| **Limbaj** | C (standard C99) |
| **MPI** | OpenMPI (`mpicc` / `mpirun`) |
| **Build** | GNU Make |
| **Containerizare** | Docker (imagine `jokeswar/base-ctl` + `openmpi`) |
| **Testare** | Bash + Python 3 |

### Functii MPI utilizate

| Functie | Utilizare |
|---|---|
| `MPI_Init` / `MPI_Finalize` | Initializare si terminare MPI |
| `MPI_Comm_rank` / `MPI_Comm_size` | Obtinere rank si numar procese |
| `MPI_Allgather` | Distribuire ID-uri intre toate nodurile |
| `MPI_Barrier` | Sincronizare dupa constructia finger table |
| `MPI_Send` / `MPI_Recv` | Comunicare punct-la-punct (lookup-uri) |

---

## Structura proiectului

```
tema2-2025-public-main/
├── Dockerfile              # Configurare container Docker cu OpenMPI
├── local.sh                # Script pentru build, test si rulare locala via Docker
├── README.md               # Acest fisier
│
├── src/
│   ├── Makefile             # Compilare cu mpicc
│   ├── tema2.c              # Codul sursa principal (implementare CHORD)
│   └── tema2                # Executabil compilat
│
└── checker/
    ├── checker.sh           # Script de testare automata (8 teste)
    ├── check_lookup.py      # Verificare corectitudine + eficienta lookup
    └── tests/
        ├── test1/ ... test8/
        │   ├── in0.txt ... inN.txt   # Fisiere de intrare per proces
        │   └── expected.txt          # Rezultate asteptate
```

---

## Compilare si rulare

### Compilare

```bash
cd src/
make build
```

Rezulta executabilul `tema2` compilat cu `mpicc -Wall -Wextra -O2`.

### Rulare manuala

```bash
# Copiaza fisierele de intrare in directorul curent
cp checker/tests/test1/in*.txt .

# Ruleaza cu N procese (N = numarul de fisiere inX.txt)
mpirun --oversubscribe -np 3 ./src/tema2
```

### Rulare via Docker

```bash
# Build + test complet
./local.sh checker

# Doar build imagine Docker
./local.sh docker build

# Sesiune interactiva in container
./local.sh docker interactive
```

### Curatare

```bash
cd src/
make clean
```

---

## Testare

Proiectul include **8 teste** cu evaluare automata pe doua criterii:

| Criteriu | Punctaj | Descriere |
|---|---|---|
| **Corectitudine** | 5 puncte/test (40 total) | Succesorul gasit este cel corect |
| **Eficienta** | 5 puncte/test (40 total) | Numarul de hop-uri este `<= ceil(log2(N)) + 2` |

### Rulare teste

```bash
cd checker/
bash checker.sh
```

### Rezultate posibile per test

| Rezultat | Punctaj | Descriere |
|---|---|---|
| `PASS TOTAL` | 10/10 | Corect si eficient |
| `PASS PARTIAL` | 5/10 | Corect dar prea multe hop-uri |
| `FAIL` | 0/10 | Succesor gresit sau timeout (10s) |

---

## Format intrare / iesire

### Intrare

Fiecare proces MPI citeste un fisier `inX.txt` (unde X = rank-ul procesului):

```
<ID_CHORD>
<numar_lookup-uri>
<cheie_1>
<cheie_2>
...
```

**Exemplu** (`in0.txt` — nodul cu rank 0, ID CHORD = 1, cauta cheia 7):
```
1
1
7
```

### Iesire

Formatul output-ului pentru fiecare lookup:

```
Lookup <cheie>: <nod_1> -> <nod_2> -> ... -> <nod_responsabil>
```

**Exemplu:**
```
Lookup 7: 1 -> 5 -> 10
```

Aceasta indica faptul ca lookup-ul pentru cheia `7` a pornit de la nodul `1`, a trecut prin nodul `5`, iar nodul responsabil (succesorul cheii) este `10`.