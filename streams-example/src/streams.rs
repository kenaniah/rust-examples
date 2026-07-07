use std::time::Duration;

use futures::Stream;
use futures::stream::unfold;

/// A clock that fires once per `period`.
///
/// The first tick is *delayed* (not immediate), so the first
/// reporting window has data in it.
pub(crate) fn tick_stream(period: Duration) -> impl Stream<Item = ()> {
    unfold((), move |()| async move {
        tokio::time::sleep(period).await;
        Some(((), ()))
    })
}
