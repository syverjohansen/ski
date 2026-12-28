"""Verbatim pinned Alpine comparison kernels; no fitting or parameter search."""
import numpy as np
def calc_Svec(Place_vector):
    '''
    Convert the race results (place vector) into actual value for each athlete.
    Input:
        Place_vector: the place of each athlete, an array of sorted integer values, [P1, P2, ... Pn] so that P1 <= P2 ... <= Pn
    Output:
        S_vector: the actual score of each athlete (winning, drawing, or losing) against the (n-1) athletes, an array of float values, [S1, S2, ... Sn]
            win = 1
            draw = 1 / 2
    '''
    # Getting the length of the place vector and the set of the place_vector
    n, n_unique = len(Place_vector), len(set(Place_vector))

    # If no draws:
    if n==n_unique:
        # Reverses the order of the places to show how many wins a person got
        S_vector = np.arange(n)[::-1]
        return S_vector
    # If there are draws
    else:
        Place_vector, S_vector = np.array(Place_vector), list()
        for p in Place_vector:
            draws = np.count_nonzero(Place_vector == p)-1
            wins = (Place_vector>p).sum()
            score = wins*1 + draws*.5
            S_vector.append(score)
        return np.array(S_vector)


def calc_Evec(R_vector, basis=10, difference=400):
    '''
    Compute the expected value of each athlete winning against all the other (n-1) athletes.
    Input:
        R_vector: the ELO rating of each athlete, an array of float values, [R1, R2, ... Rn]
    Output:
        E_vector: the expected value of each athlete winning against all the (n-1) athletes, an array of float values, [E1, E2, ... En]
    '''

    # R_vector is the list of previous elo scores for each skier.  Going to convert to an array and get its size
    R_vector = np.array(R_vector)
    n = R_vector.size

    # R_mat_col creates a matrix of the elo scores
    # Then we transpose the matrix.  Now each row is each skiers pelo, and each column represents all the pelos
    R_mat_col = np.tile(R_vector, (n,1))
    R_mat_row = np.transpose(R_mat_col)

    # Now this computes the expected score for the Elo matchup
    E_matrix = 1/(1+basis**((R_mat_row-R_mat_col)/difference))

    # We are not interested in self-matchups
    np.fill_diagonal(E_matrix, 0)

    # Sum of expected scores for each player against all other players
    E_vector = np.sum(E_matrix, axis=0)

    return E_vector


def calc_Svec_partial(Place_vector, has_real_elo, basis=10, difference=400):
    '''
    Calculate actual score only against opponents with real Elo.
    '''
    Place_vector = np.asarray(Place_vector)
    has_real_elo = np.asarray(has_real_elo, dtype=bool)
    n = len(Place_vector)

    place_row = Place_vector.reshape(-1, 1)
    place_col = Place_vector.reshape(1, -1)

    wins_matrix = (place_row < place_col).astype(float)
    draws_matrix = (place_row == place_col).astype(float) * 0.5

    real_elo_mask = has_real_elo.reshape(1, -1)

    np.fill_diagonal(wins_matrix, 0)
    np.fill_diagonal(draws_matrix, 0)

    S_vector = np.sum((wins_matrix + draws_matrix) * real_elo_mask, axis=1)

    return S_vector


def calc_Evec_partial(R_vector, has_real_elo, basis=10, difference=400):
    '''
    Calculate expected score only against opponents with real Elo.
    '''
    R_vector = np.asarray(R_vector, dtype=float)
    has_real_elo = np.asarray(has_real_elo, dtype=bool)
    n = R_vector.size

    R_row = R_vector.reshape(-1, 1)
    R_col = R_vector.reshape(1, -1)

    E_matrix = 1.0 / (1.0 + basis ** ((R_col - R_row) / difference))

    np.fill_diagonal(E_matrix, 0)

    real_elo_mask = has_real_elo.reshape(1, -1)

    E_vector = np.sum(E_matrix * real_elo_mask, axis=1)

    return E_vector
