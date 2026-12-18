//! Reading a `Query` or `Scan` page by page.
//!
//! Two rules every paging loop needs and most hand-rolled ones missed: the
//! SDK can deserialize a `LastEvaluatedKey` of `{}` as `Some(empty)`, which
//! is the end and not a cursor (sending it back never completes), and a
//! loop over a table that can grow needs a named cap so a runaway table is
//! a typed error instead of an unbounded read.
//!
//! A read prepared by `tabulary` already reads an empty key as the end and
//! hands back an opaque cursor bound to its query; [`collect_cursor_pages`]
//! gives it the same cap.

use std::fmt;
use std::future::Future;

use aws_sdk_dynamodb::operation::query::QueryOutput;
use aws_sdk_dynamodb::operation::scan::ScanOutput;

use crate::Item;

/// The cursor a page's `LastEvaluatedKey` means: `None` at the end, with
/// an empty key read as the end too.
pub fn next_page(last_evaluated_key: Option<Item>) -> Option<Item> {
    last_evaluated_key.filter(|key| !key.is_empty())
}

/// One page's rows and the cursor to the next, already normalized by
/// [`next_page`].
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Page {
    pub items: Vec<Item>,
    pub next: Option<Item>,
}

impl From<QueryOutput> for Page {
    fn from(output: QueryOutput) -> Self {
        Self {
            items: output.items.unwrap_or_default(),
            next: next_page(output.last_evaluated_key),
        }
    }
}

impl From<ScanOutput> for Page {
    fn from(output: ScanOutput) -> Self {
        Self {
            items: output.items.unwrap_or_default(),
            next: next_page(output.last_evaluated_key),
        }
    }
}

/// A read needed more pages than its cap. A partial result would read as
/// the whole, so none is returned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TooManyPages {
    pub cap: usize,
}

impl fmt::Display for TooManyPages {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "read exceeds {} pages", self.cap)
    }
}

impl std::error::Error for TooManyPages {}

/// Every row of a paged read, fetching from the start until the cursor
/// ends, or [`TooManyPages`] once `cap` pages (pass a named const) have
/// not reached the end. `fetch` sends one request from the given cursor
/// (`None` for the first page) and maps its failure into the caller's
/// error, which also says what running out of pages means to it.
pub async fn collect_pages<F, Fut, E>(cap: usize, mut fetch: F) -> Result<Vec<Item>, E>
where
    F: FnMut(Option<Item>) -> Fut,
    Fut: Future<Output = Result<Page, E>>,
    E: From<TooManyPages>,
{
    collect(cap, |start| {
        let page = fetch(start);
        async move { page.await.map(|page| (page.items, page.next)) }
    })
    .await
}

/// [`collect_pages`] for a query or scan prepared by `tabulary`: `fetch`
/// builds the request from the given cursor (`None` for the first page),
/// sends it and decodes the page into the caller's error.
pub async fn collect_cursor_pages<P, C, F, Fut, E>(cap: usize, mut fetch: F) -> Result<Vec<P>, E>
where
    F: FnMut(Option<C>) -> Fut,
    Fut: Future<Output = Result<tabulary::Page<P, C>, E>>,
    E: From<TooManyPages>,
{
    collect(cap, |start| {
        let page = fetch(start);
        async move { page.await.map(|page| (page.items, page.next)) }
    })
    .await
}

/// The one capped loop: rows in page order, ending when a page names no
/// next start.
async fn collect<P, C, F, Fut, E>(cap: usize, mut fetch: F) -> Result<Vec<P>, E>
where
    F: FnMut(Option<C>) -> Fut,
    Fut: Future<Output = Result<(Vec<P>, Option<C>), E>>,
    E: From<TooManyPages>,
{
    let mut rows = Vec::new();
    let mut start = None;
    for _ in 0..cap {
        let (items, next) = fetch(start).await?;
        rows.extend(items);
        start = next;
        if start.is_none() {
            return Ok(rows);
        }
    }
    Err(TooManyPages { cap }.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_sdk_dynamodb::types::AttributeValue;

    fn row(n: u32) -> Item {
        Item::from([("pk".to_owned(), AttributeValue::N(n.to_string()))])
    }

    #[derive(Debug, PartialEq)]
    enum Failure {
        Store,
        TooMany(TooManyPages),
    }

    impl From<TooManyPages> for Failure {
        fn from(error: TooManyPages) -> Self {
            Self::TooMany(error)
        }
    }

    /// A table of `pages` pages of one row each; the cursor is the next
    /// page's row, and the last page answers `last` as its key.
    fn fake(
        pages: u32,
        last: Option<Item>,
    ) -> impl FnMut(Option<Item>) -> std::future::Ready<Result<Page, Failure>> {
        let mut seen = 0u32;
        move |start: Option<Item>| {
            let at = start.map_or(0, |key| key["pk"].as_n().unwrap().parse().unwrap());
            assert_eq!(at, seen, "each page starts at the previous cursor");
            seen += 1;
            let key = if at + 1 < pages {
                Some(row(at + 1))
            } else {
                last.clone()
            };
            std::future::ready(Ok(QueryOutput::builder()
                .items(row(at))
                .set_last_evaluated_key(key)
                .build()
                .into()))
        }
    }

    #[test]
    fn an_empty_key_is_the_end_not_a_cursor() {
        assert_eq!(next_page(Some(Item::new())), None);
        assert_eq!(next_page(None), None);
        assert_eq!(next_page(Some(row(1))), Some(row(1)));
    }

    /// A hand-rolled loop that sent `{}` back as the start key re-read
    /// the first page until its cap; the helper stops at the empty key.
    #[tokio::test]
    async fn a_read_ends_at_an_empty_last_key() {
        let rows = collect_pages(8, fake(3, Some(Item::new()))).await.unwrap();
        assert_eq!(rows, vec![row(0), row(1), row(2)]);
        let rows = collect_pages(3, fake(3, None)).await.unwrap();
        assert_eq!(rows.len(), 3, "exactly the cap is enough");
    }

    #[tokio::test]
    async fn a_read_past_its_cap_is_a_typed_refusal() {
        assert_eq!(
            collect_pages(2, fake(3, None)).await,
            Err(Failure::TooMany(TooManyPages { cap: 2 }))
        );
        assert_eq!(TooManyPages { cap: 2 }.to_string(), "read exceeds 2 pages");
    }

    #[tokio::test]
    async fn a_failed_page_fails_the_read() {
        let mut calls = 0;
        let failing = |start: Option<Item>| {
            calls += 1;
            std::future::ready(match start {
                None => Ok(Page {
                    items: vec![row(0)],
                    next: Some(row(1)),
                }),
                Some(_) => Err(Failure::Store),
            })
        };
        assert_eq!(collect_pages(8, failing).await, Err(Failure::Store));
        assert_eq!(calls, 2);
    }

    #[test]
    fn a_scan_page_normalizes_like_a_query_page() {
        let page = Page::from(
            ScanOutput::builder()
                .set_last_evaluated_key(Some(Item::new()))
                .build(),
        );
        assert_eq!(page, Page::default());
    }

    fn cursor_page(items: Vec<u32>, next: Option<u32>) -> tabulary::Page<u32, u32> {
        tabulary::Page {
            count: items.len() as i32,
            scanned_count: items.len() as i32,
            items,
            next,
            capacity: None,
        }
    }

    /// A typed read's cursor resumes the next page, and the same cap
    /// refuses a read that would not end.
    #[tokio::test]
    async fn a_cursor_read_follows_its_cursors_under_the_cap() {
        let fetch = |start: Option<u32>| {
            let at = start.unwrap_or(0);
            std::future::ready(Ok::<_, Failure>(cursor_page(
                vec![at * 10, at * 10 + 1],
                (at < 2).then_some(at + 1),
            )))
        };
        assert_eq!(
            collect_cursor_pages(3, fetch).await,
            Ok(vec![0, 1, 10, 11, 20, 21])
        );
        assert_eq!(
            collect_cursor_pages(2, fetch).await,
            Err(Failure::TooMany(TooManyPages { cap: 2 }))
        );
    }
}
