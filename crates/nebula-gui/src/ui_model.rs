//! Showing changed lists in the window.

use std::rc::Rc;

use slint::{Model, ModelRc, VecModel};

/// Indices of rows that differ between `old` and `new`, or `None` if the row
/// count or any row's key changed (the caller then replaces the whole model, so
/// a press can't be released onto a different row after a reorder).
fn changed_rows<T: PartialEq, K: PartialEq>(
    old: &[T],
    new: &[T],
    key: impl Fn(&T) -> K,
) -> Option<Vec<usize>> {
    if old.len() != new.len() || old.iter().zip(new).any(|(a, b)| key(a) != key(b)) {
        return None;
    }
    let pairs = old.iter().zip(new).enumerate();
    Some(pairs.filter(|(_, (a, b))| a != b).map(|p| p.0).collect())
}

/// Shows `new` in `model`.
///
/// `set_vec` rebuilds every row and drops a click whose press landed on the old
/// one. With the same rows in the same order, only those that changed are
/// updated, in place.
pub(crate) fn sync_vec_model<T: Clone + PartialEq + 'static, K: PartialEq>(
    model: &VecModel<T>,
    new: Vec<T>,
    key: impl Fn(&T) -> K,
) {
    let old: Vec<T> = model.iter().collect();
    match changed_rows(&old, &new, key) {
        Some(changed) => {
            for i in changed {
                model.set_row_data(i, new[i].clone());
            }
        }
        None => model.set_vec(new),
    }
}

/// Shows `rows` in `current`, or in a new list for `set` the first time.
pub fn show_rows<T: Clone + PartialEq + 'static, K: PartialEq>(
    current: ModelRc<T>,
    rows: Vec<T>,
    key: impl Fn(&T) -> K,
    set: impl FnOnce(ModelRc<T>),
) {
    match current.as_any().downcast_ref::<VecModel<T>>() {
        Some(model) => sync_vec_model(model, rows, key),
        None => set(ModelRc::from(Rc::new(VecModel::from(rows)))),
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use slint::ModelExt;

    use super::*;

    #[test]
    fn test_changed_rows_lists_only_differing_rows_when_count_and_keys_are_unchanged() {
        // Rows are (key, status).
        let key = |r: &(&str, i32)| r.0.to_string();
        let rows = [("a", 1), ("b", 2), ("c", 3)];
        assert_eq!(changed_rows(&rows, &rows[..2], key), None);
        assert_eq!(changed_rows(&rows[..2], &rows, key), None);
        assert_eq!(changed_rows(&rows, &rows, key), Some(vec![]));
        assert_eq!(
            changed_rows(&rows, &[("a", 1), ("b", 9), ("c", 3)], key),
            Some(vec![1])
        );
        assert_eq!(
            changed_rows(&rows, &[("a", 0), ("b", 2), ("c", 4)], key),
            Some(vec![0, 2])
        );
        assert_eq!(
            changed_rows::<(&str, i32), String>(&[], &[], key),
            Some(vec![])
        );
        // Same count but a different game at a row (a reorder): replace the whole
        // model, so a press can't be released onto another game.
        assert_eq!(
            changed_rows(&rows, &[("a", 1), ("c", 3), ("b", 2)], key),
            None
        );
        assert_eq!(
            changed_rows(&rows, &[("a", 1), ("b", 2), ("d", 3)], key),
            None
        );
    }

    #[test]
    fn test_sync_vec_model_updates_rows_in_place() {
        let model = Rc::new(VecModel::from(vec![("a", 1), ("b", 2)]));
        // Sees every row that is rebuilt.
        let rebuilt = Rc::new(RefCell::new(vec![]));
        let log = rebuilt.clone();
        let window = model.clone().filter(move |row| {
            log.borrow_mut().push(*row);
            true
        });
        assert_eq!(window.row_count(), 2);
        for (new, expected) in [
            (vec![("a", 1), ("b", 9)], vec![("b", 9)]),
            (vec![("a", 1), ("b", 9)], vec![]),
            (vec![("b", 9), ("a", 1)], vec![("b", 9), ("a", 1)]),
            (vec![("b", 9)], vec![("b", 9)]),
            (vec![], vec![]),
        ] {
            rebuilt.borrow_mut().clear();
            sync_vec_model(&model, new.clone(), |r| r.0);
            assert_eq!(model.iter().collect::<Vec<_>>(), new);
            assert_eq!(window.row_count(), new.len());
            assert_eq!(*rebuilt.borrow(), expected);
        }
    }
}
