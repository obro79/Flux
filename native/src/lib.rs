//! Short windows for Bollinger bands and log-return volatility.
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

/// Recompute from a small ring so an evicted outlier leaves no rounding residue.
#[pyclass(module = "flux_native")]
struct RollingMoments {
    values: Vec<f64>,
    window_size: usize,
    next: usize,
}

#[pymethods]
impl RollingMoments {
    #[new]
    fn new(window_size: isize) -> PyResult<Self> {
        if window_size <= 0 {
            return Err(PyValueError::new_err("window_size must be positive"));
        }
        Ok(Self {
            values: Vec::new(),
            window_size: window_size as usize,
            next: 0,
        })
    }

    /// Return the mean and population standard deviation once the window fills.
    fn add(&mut self, value: f64) -> PyResult<Option<(f64, f64)>> {
        if !value.is_finite() {
            return Err(PyValueError::new_err("expected a finite value"));
        }
        if self.values.len() < self.window_size {
            self.values.push(value);
            if self.values.len() < self.window_size {
                return Ok(None);
            }
        } else {
            self.values[self.next] = value;
            self.next = (self.next + 1) % self.window_size;
        }
        Ok(Some(moments(&self.values)))
    }
}

fn moments(values: &[f64]) -> (f64, f64) {
    let (mean, variance) = centered(values, 1.0);
    if variance.is_normal() || values.iter().all(|x| *x == values[0]) {
        return (mean, variance.sqrt());
    }

    // A finite spread can overflow or underflow when squared. Only rescale
    // extreme inputs, keeping ordinary windows free of extra divisions.
    let scale = values.iter().map(|x| x.abs()).fold(0.0, f64::max);
    let (mean, variance) = centered(values, scale);
    (mean * scale, variance.sqrt() * scale)
}

fn centered(values: &[f64], scale: f64) -> (f64, f64) {
    // Work in offsets throughout. Adding the mean back to a large price
    // before computing the spread would round away sub-tick differences.
    let origin = values[0] / scale;
    let n = values.len() as f64;
    let mean_offset = values.iter().map(|x| x / scale - origin).sum::<f64>() / n;
    let sum_squares = values
        .iter()
        .map(|x| ((x / scale - origin) - mean_offset).powi(2))
        .sum::<f64>();
    (origin + mean_offset, sum_squares / n)
}

#[pymodule]
fn flux_native(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<RollingMoments>()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn warms_up_and_evicts_in_arrival_order() {
        let mut window = RollingMoments::new(2).unwrap();
        assert_eq!(window.add(1e14).unwrap(), None);
        window.add(1.).unwrap();
        assert_eq!(window.add(3.).unwrap(), Some((2., 1.)));
        assert_eq!(window.add(3.).unwrap(), Some((3., 0.)));
    }

    #[test]
    fn preserves_spreads_smaller_than_the_rounded_mean() {
        let price = 1e12_f64;
        let next = price.next_up();
        assert_eq!(moments(&[price, next]).1, (next - price) / 2.);
    }
}
